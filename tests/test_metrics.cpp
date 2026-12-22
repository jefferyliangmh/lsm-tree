// ============================================================================
// 文件: tests/test_metrics.cpp
// 模块: 测量基础设施单元测试
// 职责: 守护固定桶直方图边界、最近秩百分位、采样分母与弱一致快照口径。
// ============================================================================
#include "lsm/metrics.h"
#include "lsm/util/thread_pool.h"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <future>
#include <limits>
#include <new>
#include <thread>
#include <vector>

#define REQUIRE_METRIC(condition) do { \
    if (!(condition)) { \
        std::fprintf(stderr, "metrics unit check failed: %s (%s:%d)\n", \
            #condition, __FILE__, __LINE__); \
        return 1; \
    } \
} while (false)

int main() {
    using namespace lsm;
    static_assert(sizeof(AtomicDurationCounter) <= 128,
        "未启用测量的阶段计数器应保持紧凑，分片目录按需分配");
    static_assert(sizeof(AtomicLatencyHistogram) <= 1024,
        "直方图不应在对象内常驻完整分片指针目录");
    {
        AtomicLatencyHistogram histogram;
        auto empty = histogram.SnapshotQuiescent();
        REQUIRE_METRIC(empty.count == 0);
        REQUIRE_METRIC(!empty.ObservedSamplingRatioAvailable());
        REQUIRE_METRIC(empty.PercentileNs(50) == 0);
        histogram.Record(0);
        histogram.Record(1);
        histogram.Record(2);
        histogram.Record(3);
        histogram.Record(4);
        histogram.Record(std::numeric_limits<uint64_t>::max());
        const auto s = histogram.SnapshotQuiescent();
        REQUIRE_METRIC(s.count == 6);
        REQUIRE_METRIC(s.total_ns == std::numeric_limits<uint64_t>::max());
        REQUIRE_METRIC(s.total_ns_overflow);
        const auto p0 = s.PercentileBounds(0);
        REQUIRE_METRIC(p0.available);
        REQUIRE_METRIC(p0.rank == 1);
        REQUIRE_METRIC(p0.lower_bound_ns == 0 && p0.upper_bound_ns == 1);
        REQUIRE_METRIC(s.PercentileNs(0) == 1);
        const auto p100 = s.PercentileBounds(100);
        REQUIRE_METRIC(p100.available);
        REQUIRE_METRIC(p100.rank == 6);
        REQUIRE_METRIC(p100.lower_bound_ns == (uint64_t{1} << 63));
        REQUIRE_METRIC(p100.upper_bound_ns == std::numeric_limits<uint64_t>::max());
        REQUIRE_METRIC(s.PercentileNs(100) == std::numeric_limits<uint64_t>::max());
        REQUIRE_METRIC(!s.weakly_consistent && s.quiescent_snapshot);
        const auto p50 = s.PercentileBounds(50);
        REQUIRE_METRIC(p50.available);
        REQUIRE_METRIC(p50.rank == 3);
        REQUIRE_METRIC(p50.lower_bound_ns == 2 && p50.upper_bound_ns == 3);
        REQUIRE_METRIC(s.PercentileNs(50) == 3);
        REQUIRE_METRIC(s.max_ns == std::numeric_limits<uint64_t>::max());

        LatencyHistogramSnapshot saturated_count;
        saturated_count.count = 1;
        saturated_count.buckets[0] = 1;
        saturated_count.count_overflow = true;
        REQUIRE_METRIC(!saturated_count.PercentileBounds(50).available);
        saturated_count.count_overflow = false;
        saturated_count.buckets_overflow = true;
        REQUIRE_METRIC(!saturated_count.PercentileBounds(50).available);

        LatencyHistogramSnapshot zero_sample_ratio;
        zero_sample_ratio.quiescent_snapshot = true;
        zero_sample_ratio.eligible_count = 64;
        REQUIRE_METRIC(zero_sample_ratio.ObservedSamplingRatioAvailable());
        REQUIRE_METRIC(zero_sample_ratio.ObservedSamplingRatio() == 0.0);
        zero_sample_ratio.eligible_count = 0;
        REQUIRE_METRIC(!zero_sample_ratio.ObservedSamplingRatioAvailable());
        zero_sample_ratio.eligible_count = 64;
        zero_sample_ratio.count = 65;
        REQUIRE_METRIC(!zero_sample_ratio.ObservedSamplingRatioAvailable());

        // 弱一致快照可能在 Record 的“先桶、后 count”之间被读取；
        // 两类不一致方向都必须使分位数不可用，而不是返回貌似精确的边界。
        LatencyHistogramSnapshot bucket_ahead;
        bucket_ahead.count = 1;
        bucket_ahead.buckets[0] = 2;
        REQUIRE_METRIC(!bucket_ahead.PercentileBounds(50).available);
        LatencyHistogramSnapshot count_ahead;
        count_ahead.count = 2;
        count_ahead.buckets[0] = 1;
        REQUIRE_METRIC(!count_ahead.PercentileBounds(50).available);
    }
    {
        // Reset 只在生产者静止的窗口边界使用：清空样本/分母/溢出状态，保留 interval。
        AtomicLatencyHistogram histogram;
        histogram.SetSamplingInterval(2);
        for (int i = 0; i < 4; ++i) {
            ScopedLatencyTimer timer(histogram, true);
        }
        auto before = histogram.Snapshot();
        REQUIRE_METRIC(before.eligible_count == 4 && before.count == 2);
        histogram.Record((std::numeric_limits<uint64_t>::max)());
        histogram.Record(1);
        REQUIRE_METRIC(histogram.Snapshot().total_ns_overflow);
        histogram.Reset();
        auto reset = histogram.SnapshotQuiescent();
        REQUIRE_METRIC(reset.eligible_count == 0 && reset.count == 0);
        REQUIRE_METRIC(reset.total_ns == 0 && reset.max_ns == 0);
        REQUIRE_METRIC(reset.sampling_interval == 2);
        REQUIRE_METRIC(!reset.total_ns_overflow && !reset.count_overflow);
        REQUIRE_METRIC(!reset.eligible_count_overflow && !reset.buckets_overflow);
        for (int i = 0; i < 2; ++i) {
            ScopedLatencyTimer timer(histogram, true);
        }
        const auto after = histogram.SnapshotQuiescent();
        REQUIRE_METRIC(after.eligible_count == 2 && after.count == 1);
        REQUIRE_METRIC(after.sampling_interval == 2);
    }
    {
        // 独立使用直方图时仍保持历史默认 1/64，不依赖 DB 显式配置。
        AtomicLatencyHistogram default_histogram;
        for (int i = 0; i < 64; ++i) {
            ScopedLatencyTimer timer(default_histogram, true);
        }
        const auto defaults = default_histogram.SnapshotQuiescent();
        REQUIRE_METRIC(defaults.sampling_interval == 64);
        REQUIRE_METRIC(defaults.eligible_count == 64);
        REQUIRE_METRIC(defaults.count == 1);
    }
    {
        AtomicLatencyHistogram histogram;
        histogram.SetSamplingInterval(64);
        for (int i = 0; i < 100; ++i) {
            ScopedLatencyTimer timer(histogram, true);
        }
        const auto s = histogram.Snapshot();
        REQUIRE_METRIC(s.eligible_count == 100);
        REQUIRE_METRIC(s.count == 1); // 第 64 个 eligible 调用被采样
        REQUIRE_METRIC(s.sampling_interval == 64);
        REQUIRE_METRIC(s.ObservedSamplingRatio() == 0.01);
        REQUIRE_METRIC(s.weakly_consistent);
    }
    {
        // 采样间隔变更只在值变化时发布；从采样关闭切换为启用、
        // 再关闭时，快照必须反映当前配置，不能残留旧 interval。
        AtomicLatencyHistogram histogram;
        histogram.SetSamplingInterval(64);
        (void)histogram.MarkEligible();
        REQUIRE_METRIC(histogram.Snapshot().sampling_interval == 64);
        histogram.SetSamplingInterval(0);
        (void)histogram.MarkEligible();
        auto disabled = histogram.Snapshot();
        REQUIRE_METRIC(disabled.sampling_interval == 0);
        REQUIRE_METRIC(disabled.eligible_count == 2);
        histogram.SetSamplingInterval(8);
        (void)histogram.MarkEligible();
        const auto enabled = histogram.Snapshot();
        REQUIRE_METRIC(enabled.sampling_interval == 8);
        REQUIRE_METRIC(enabled.eligible_count == 3);
        REQUIRE_METRIC(enabled.mixed_sampling_intervals);
    }
    {
        const uint64_t max = (std::numeric_limits<uint64_t>::max)();
        DurationSnapshot no_events;
        no_events.quiescent_snapshot = true;
        REQUIRE_METRIC(!no_events.ObservedSamplingRatioAvailable());
        no_events.eligible_calls = 8;
        REQUIRE_METRIC(no_events.ObservedSamplingRatioAvailable());
        REQUIRE_METRIC(no_events.ObservedSamplingRatio() == 0.0);
        no_events.calls = 9;
        REQUIRE_METRIC(!no_events.ObservedSamplingRatioAvailable());
        REQUIRE_METRIC(!no_events.EstimatedTotalNsAvailable());

        DurationSnapshot base;
        base.total_ns = max - 4;
        base.calls = 2;
        base.eligible_calls = 4;
        base.max_ns = 7;
        base.sampling_interval = 8;
        DurationSnapshot active;
        active.total_ns = 10;
        active.calls = 3;
        active.eligible_calls = 5;
        active.max_ns = 11;
        active.sampling_interval = 64;
        MergeDurationSnapshot(&base, active);
        REQUIRE_METRIC(base.total_ns == max);
        REQUIRE_METRIC(base.total_ns_overflow);
        REQUIRE_METRIC(base.calls == 5);
        REQUIRE_METRIC(base.eligible_calls == 9);
        REQUIRE_METRIC(base.max_ns == 11);
        REQUIRE_METRIC(base.sampling_interval == 64);
        REQUIRE_METRIC(base.mixed_sampling_intervals);
        REQUIRE_METRIC(!base.EstimatedTotalNsAvailable());
        REQUIRE_METRIC(base.EstimatedTotalNsOverflowed());
        REQUIRE_METRIC(base.EstimatedTotalNs() == max);
        REQUIRE_METRIC(base.weakly_consistent);

        DurationSnapshot active_overflow;
        active_overflow.total_ns = max;
        active_overflow.total_ns_overflow = true;
        DurationSnapshot empty_base;
        MergeDurationSnapshot(&empty_base, active_overflow);
        REQUIRE_METRIC(empty_base.total_ns == max);
        REQUIRE_METRIC(empty_base.total_ns_overflow);

        DurationSnapshot normal_base;
        normal_base.total_ns = 100;
        normal_base.calls = 2;
        normal_base.eligible_calls = 8;
        DurationSnapshot normal_active;
        normal_active.total_ns = 25;
        normal_active.calls = 1;
        normal_active.eligible_calls = 4;
        MergeDurationSnapshot(&normal_base, normal_active);
        REQUIRE_METRIC(normal_base.total_ns == 125);
        REQUIRE_METRIC(!normal_base.total_ns_overflow);
        REQUIRE_METRIC(normal_base.calls == 3);
        REQUIRE_METRIC(normal_base.eligible_calls == 12);
    }
    {
        // 关闭时间观测时，队列深度与 running 仍必须准确；否则 backlog
        // 会悄悄退化成 queued-only，破坏默认配置下的背压/运维口径。
        util::ThreadPool pool(1, "metrics-disabled-test");
        std::promise<void> started;
        std::promise<void> release;
        auto started_future = started.get_future();
        auto release_future = release.get_future().share();
        REQUIRE_METRIC(pool.Submit([&] {
            started.set_value();
            release_future.wait();
        }));
        const bool task_started =
            started_future.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
        const uint64_t running_while_blocked = pool.Running();
        release.set_value();
        pool.Shutdown();
        REQUIRE_METRIC(task_started);
        REQUIRE_METRIC(running_while_blocked == 1);
        REQUIRE_METRIC(pool.Running() == 0);
        REQUIRE_METRIC(pool.Completed() == 1);
        REQUIRE_METRIC(pool.Submitted() == 1);
        REQUIRE_METRIC(pool.Started() == 1);
        REQUIRE_METRIC(pool.QueueWaitNs() == 0);
        REQUIRE_METRIC(pool.RunNs() == 0);
    }
    {
        // 确定性制造一个在途任务和一个排队任务，验证队列年龄/在途年龄、
        // 排队等待累计与任务运行累计均来自真实线程池执行边界。
        util::ThreadPool pool(1, "metrics-queue-test", true);
        std::promise<void> first_started;
        std::promise<void> release_first;
        std::promise<void> second_started;
        auto first_started_future = first_started.get_future();
        auto release_first_future = release_first.get_future().share();
        auto second_started_future = second_started.get_future();

        const bool first_submitted = pool.Submit([&] {
            first_started.set_value();
            release_first_future.wait();
        });
        const bool first_ready =
            first_started_future.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
        bool second_submitted = false;
        if (first_ready)
            second_submitted = pool.Submit([&] { second_started.set_value(); });

        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        const bool queue_state_ok = first_ready && second_submitted &&
            pool.Queued() == 1 && pool.Running() == 1 &&
            pool.Submitted() == 2 && pool.Started() == 1 &&
            pool.OldestQueuedAgeNs() > 0 && pool.OldestInflightAgeNs() > 0;

        // 即使前面的断言条件不成立也先释放任务，避免失败路径的池析构永久等待。
        release_first.set_value();
        const bool second_ready = second_submitted &&
            second_started_future.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
        pool.Shutdown();

        REQUIRE_METRIC(first_submitted && first_ready);
        REQUIRE_METRIC(queue_state_ok);
        REQUIRE_METRIC(second_ready);
        REQUIRE_METRIC(pool.Queued() == 0);
        REQUIRE_METRIC(pool.Running() == 0);
        REQUIRE_METRIC(pool.Submitted() == 2);
        REQUIRE_METRIC(pool.Started() == 2);
        REQUIRE_METRIC(pool.Completed() == 2);
        REQUIRE_METRIC(pool.QueueWaitNs() > 0);
        REQUIRE_METRIC(pool.RunNs() > 0);
        REQUIRE_METRIC(pool.OldestQueuedAgeNs() == 0);
        REQUIRE_METRIC(pool.OldestInflightAgeNs() == 0);
    }
    {
        AtomicLatencyHistogram histogram;
        AtomicDurationCounter duration;
        duration.Record(10);
        duration.Record(30);
        const auto d = duration.SnapshotQuiescent();
        REQUIRE_METRIC(d.calls == 2 && d.total_ns == 40 && d.max_ns == 30);
        REQUIRE_METRIC(!d.total_ns_overflow);
        AtomicDurationCounter merged;
        merged.Merge(d);
        const auto m = merged.SnapshotQuiescent();
        REQUIRE_METRIC(m.calls == 2 && m.total_ns == 40 && m.max_ns == 30);
        REQUIRE_METRIC(!m.total_ns_overflow);
    }
    {
        // 累计耗时达到 uint64 上限后饱和，不允许回绕成较小的“正常”耗时。
        AtomicDurationCounter duration;
        duration.Record(std::numeric_limits<uint64_t>::max() - 7);
        duration.Record(8);
        duration.Record(1);
        const auto saturated = duration.SnapshotQuiescent();
        REQUIRE_METRIC(saturated.total_ns == std::numeric_limits<uint64_t>::max());
        REQUIRE_METRIC(saturated.total_ns_overflow);
        REQUIRE_METRIC(saturated.EstimatedTotalNsOverflowed());
        REQUIRE_METRIC(saturated.EstimatedTotalNs() ==
            (std::numeric_limits<uint64_t>::max)());
        REQUIRE_METRIC(saturated.calls == 3);

        AtomicDurationCounter merged;
        merged.Merge(saturated);
        const auto merged_snapshot = merged.SnapshotQuiescent();
        REQUIRE_METRIC(merged_snapshot.total_ns == std::numeric_limits<uint64_t>::max());
        REQUIRE_METRIC(merged_snapshot.total_ns_overflow);
        REQUIRE_METRIC(merged_snapshot.EstimatedTotalNsOverflowed());
        REQUIRE_METRIC(merged_snapshot.calls == 3);
    }
    {
        // Duration Reset 与直方图采用相同的静止窗口边界语义，并清除混合 interval 标记。
        AtomicDurationCounter duration;
        duration.SetSamplingInterval(2);
        for (uint64_t i = 0; i < 4; ++i)
            if (duration.MarkEligible()) duration.Record(10 + i);
        REQUIRE_METRIC(duration.Snapshot().calls == 2);
        duration.Record((std::numeric_limits<uint64_t>::max)());
        duration.Record(1);
        REQUIRE_METRIC(duration.Snapshot().total_ns_overflow);
        duration.SetSamplingInterval(4);
        REQUIRE_METRIC(duration.Snapshot().mixed_sampling_intervals);
        duration.Reset();
        const auto reset = duration.SnapshotQuiescent();
        REQUIRE_METRIC(reset.eligible_calls == 0 && reset.calls == 0);
        REQUIRE_METRIC(reset.total_ns == 0 && reset.max_ns == 0);
        REQUIRE_METRIC(reset.sampling_interval == 4);
        REQUIRE_METRIC(!reset.total_ns_overflow && !reset.calls_overflow);
        REQUIRE_METRIC(!reset.eligible_calls_overflow && !reset.mixed_sampling_intervals);
        for (uint64_t i = 0; i < 4; ++i)
            if (duration.MarkEligible()) duration.Record(25);
        const auto after = duration.SnapshotQuiescent();
        REQUIRE_METRIC(after.eligible_calls == 4 && after.calls == 1);
        REQUIRE_METRIC(after.total_ns == 25 && after.sampling_interval == 4);
        REQUIRE_METRIC(after.EstimatedTotalNs() == 100);
    }
    {
        // 阶段计时器独立验证 N 次 eligible 采 1 次：未采中不读取时钟，
        // sampled calls 与 eligible 分母分别记录；扩展总量明确是估算值。
        AtomicDurationCounter duration;
        duration.SetSamplingInterval(4);
        for (uint64_t i = 0; i < 8; ++i) {
            if (duration.MarkEligible()) duration.Record(100 + i);
        }
        const auto d = duration.SnapshotQuiescent();
        REQUIRE_METRIC(d.eligible_calls == 8);
        REQUIRE_METRIC(d.calls == 2);
        REQUIRE_METRIC(d.sampling_interval == 4);
        REQUIRE_METRIC(d.total_ns == 210);
        REQUIRE_METRIC(d.max_ns == 107);
        REQUIRE_METRIC(d.ObservedSamplingRatio() == 0.25);
        REQUIRE_METRIC(d.EstimatedTotalNsAvailable());
        REQUIRE_METRIC(d.EstimatedTotalNs() == 840);
        REQUIRE_METRIC(!d.EstimatedTotalNsOverflowed());

        // 原始样本和未加总的累计值均未溢出，但按 eligible/sample 外推后
        // 超过 uint64_t 上限时，必须单独暴露“估算饱和”状态。
        DurationSnapshot estimated_overflow;
        estimated_overflow.quiescent_snapshot = true;
        estimated_overflow.total_ns =
            (std::numeric_limits<uint64_t>::max)() / 2 + 1;
        estimated_overflow.calls = 1;
        estimated_overflow.eligible_calls = 2;
        estimated_overflow.sampling_interval = 64;
        REQUIRE_METRIC(!estimated_overflow.total_ns_overflow);
        REQUIRE_METRIC(estimated_overflow.EstimatedTotalNsAvailable());
        REQUIRE_METRIC(estimated_overflow.EstimatedTotalNsOverflowed());
        REQUIRE_METRIC(estimated_overflow.EstimatedTotalNs() ==
            (std::numeric_limits<uint64_t>::max)());

        // 精确触及 uint64_t 上限也采用保守的不可精确报告语义。
        DurationSnapshot exact_ceiling;
        exact_ceiling.quiescent_snapshot = true;
        exact_ceiling.total_ns = (std::numeric_limits<uint64_t>::max)();
        exact_ceiling.calls = 1;
        exact_ceiling.eligible_calls = 1;
        REQUIRE_METRIC(exact_ceiling.EstimatedTotalNsOverflowed());

        AtomicDurationCounter merged;
        merged.SetSamplingInterval(4);
        merged.Merge(d);
        const auto m = merged.SnapshotQuiescent();
        REQUIRE_METRIC(m.eligible_calls == 8);
        REQUIRE_METRIC(m.calls == 2);
        REQUIRE_METRIC(m.total_ns == 210);
        REQUIRE_METRIC(m.EstimatedTotalNs() == 840);
        REQUIRE_METRIC(!m.EstimatedTotalNsOverflowed());

        AtomicDurationCounter disabled;
        disabled.SetSamplingInterval(0);
        for (int i = 0; i < 8; ++i)
            REQUIRE_METRIC(!disabled.MarkEligible());
        const auto off = disabled.SnapshotQuiescent();
        REQUIRE_METRIC(off.eligible_calls == 8);
        REQUIRE_METRIC(off.calls == 0);
        REQUIRE_METRIC(off.sampling_interval == 0);
        REQUIRE_METRIC(!off.EstimatedTotalNsAvailable());
        REQUIRE_METRIC(!off.EstimatedTotalNsOverflowed());
        REQUIRE_METRIC(off.EstimatedTotalNs() == 0);

        DurationSnapshot count_saturated_but_not_timed;
        count_saturated_but_not_timed.quiescent_snapshot = true;
        count_saturated_but_not_timed.sampling_interval = 0;
        count_saturated_but_not_timed.eligible_calls = UINT64_MAX;
        count_saturated_but_not_timed.eligible_calls_overflow = true;
        REQUIRE_METRIC(!count_saturated_but_not_timed.EstimatedTotalNsAvailable());
        REQUIRE_METRIC(!count_saturated_but_not_timed.EstimatedTotalNsOverflowed());
        REQUIRE_METRIC(count_saturated_but_not_timed.EstimatedTotalNs() == 0);

        DurationSnapshot mixed_samples;
        mixed_samples.quiescent_snapshot = true;
        mixed_samples.total_ns = 100;
        mixed_samples.calls = 2;
        mixed_samples.eligible_calls = 8;
        mixed_samples.sampling_interval = 4;
        mixed_samples.mixed_sampling_intervals = true;
        REQUIRE_METRIC(!mixed_samples.EstimatedTotalNsAvailable());
        REQUIRE_METRIC(!mixed_samples.EstimatedTotalNsOverflowed());
        REQUIRE_METRIC(mixed_samples.EstimatedTotalNs() == 0);

        AtomicDurationCounter partial;
        partial.SetSamplingInterval(64);
        for (uint64_t i = 0; i < 100; ++i)
            if (partial.MarkEligible()) partial.Record(100);
        const auto partial_snapshot = partial.SnapshotQuiescent();
        REQUIRE_METRIC(partial_snapshot.eligible_calls == 100);
        REQUIRE_METRIC(partial_snapshot.calls == 1);
        REQUIRE_METRIC(partial_snapshot.EstimatedTotalNs() == 10000);
    }
    {
        // 多线程同时进入同一计时器：eligible 准确汇总，分片采样数按各线程求和。
        AtomicDurationCounter concurrent;
        concurrent.SetSamplingInterval(8);
        constexpr uint64_t kPerThread = 10000;
        auto record_samples = [&concurrent] {
            for (uint64_t i = 0; i < kPerThread; ++i) {
                if (concurrent.MarkEligible()) concurrent.Record(7);
            }
        };
        std::thread t1(record_samples);
        std::thread t2(record_samples);
        std::thread t3(record_samples);
        std::thread t4(record_samples);
        t1.join();
        t2.join();
        t3.join();
        t4.join();

        const auto snapshot = concurrent.SnapshotQuiescent();
        REQUIRE_METRIC(snapshot.eligible_calls == 4 * kPerThread);
        REQUIRE_METRIC(snapshot.calls == (4 * kPerThread) / 8);
        REQUIRE_METRIC(snapshot.sampling_interval == 8);
        REQUIRE_METRIC(snapshot.total_ns == ((4 * kPerThread) / 8) * 7);
        REQUIRE_METRIC(snapshot.max_ns == 7);
        REQUIRE_METRIC(snapshot.EstimatedTotalNs() ==
            (4 * kPerThread) * 7);
    }
    {
        AtomicLatencyHistogram histogram;
        histogram.SetSamplingInterval(0);
        for (int i = 0; i < 128; ++i) {
            ScopedLatencyTimer disabled_distribution(histogram, true);
        }
        const auto s = histogram.Snapshot();
        REQUIRE_METRIC(s.eligible_count == 128);
        REQUIRE_METRIC(s.count == 0);
        REQUIRE_METRIC(s.sampling_interval == 0);
        REQUIRE_METRIC(s.ObservedSamplingRatio() == 0.0);
        REQUIRE_METRIC(!s.PercentileBounds(95).available);
        REQUIRE_METRIC(!s.PercentileBounds(std::numeric_limits<double>::quiet_NaN()).available);
    }
    {
        AtomicLatencyHistogram histogram;
        histogram.SetSamplingInterval(1);
        {
            ScopedLatencyTimer disabled(histogram, false);
        }
        const auto s = histogram.Snapshot();
        REQUIRE_METRIC(s.eligible_count == 0);
        REQUIRE_METRIC(s.count == 0);
    }
    {
        AtomicDurationCounter duration;
        {
            ScopedDurationRecorder timer(&duration, true);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            timer.Stop();
            const auto stopped = duration.Snapshot();
            REQUIRE_METRIC(stopped.calls == 1 && stopped.total_ns > 0);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            timer.Stop();
            const auto repeated = duration.Snapshot();
            REQUIRE_METRIC(repeated.calls == 1);
            REQUIRE_METRIC(repeated.total_ns == stopped.total_ns);
        }
        REQUIRE_METRIC(duration.Snapshot().calls == 1);
    }
    {
        AtomicDurationCounter sharded;
        sharded.SetSamplingInterval(8);
        constexpr uint64_t kPerThread = 10003;
        constexpr uint32_t kThreads = 4;
        std::thread workers[kThreads];
        std::atomic<uint32_t> ready{0};
        std::atomic<bool> go{false};
        for (uint32_t i = 0; i < kThreads; ++i) {
            workers[i] = std::thread([&] {
                (void)metrics_detail::CurrentMetricThreadShardSlot();
                ready.fetch_add(1, std::memory_order_release);
                while (!go.load(std::memory_order_acquire))
                    std::this_thread::yield();
                for (uint64_t n = 0; n < kPerThread; ++n)
                    if (sharded.MarkEligible()) sharded.Record(13);
            });
        }
        while (ready.load(std::memory_order_acquire) != kThreads)
            std::this_thread::yield();
        go.store(true, std::memory_order_release);
        for (auto& worker : workers) worker.join();
        const auto s = sharded.SnapshotQuiescent();
        const uint64_t expected = kThreads * (kPerThread / 8);
        REQUIRE_METRIC(s.eligible_calls == kThreads * kPerThread);
        REQUIRE_METRIC(s.calls == expected);
        REQUIRE_METRIC(s.total_ns == expected * 13);
        REQUIRE_METRIC(s.max_ns == 13);
        REQUIRE_METRIC(s.per_shard_sampling);
        REQUIRE_METRIC(!s.eligible_calls_overflow && !s.calls_overflow);
        REQUIRE_METRIC(s.sampling_interval == 8);
    }
    {
        AtomicDurationCounter duration;
        duration.SetSamplingInterval(8);
        (void)duration.MarkEligible();
        duration.SetSamplingInterval(4);
        for (int i = 0; i < 4; ++i) {
            if (duration.MarkEligible()) duration.Record(9);
        }
        const auto mixed = duration.Snapshot();
        REQUIRE_METRIC(mixed.eligible_calls == 5);
        REQUIRE_METRIC(mixed.sampling_interval == 4);
        REQUIRE_METRIC(mixed.mixed_sampling_intervals);
        REQUIRE_METRIC(!mixed.EstimatedTotalNsAvailable());
    }
    {
        AtomicLatencyHistogram histogram;
        histogram.SetSamplingInterval(16);
        constexpr uint64_t kPerThread = 4096;
        constexpr uint32_t kThreads = 4;
        std::thread workers[kThreads];
        std::atomic<uint32_t> ready{0};
        std::atomic<bool> go{false};
        for (uint32_t i = 0; i < kThreads; ++i) {
            workers[i] = std::thread([&] {
                (void)metrics_detail::CurrentMetricThreadShardSlot();
                ready.fetch_add(1, std::memory_order_release);
                while (!go.load(std::memory_order_acquire))
                    std::this_thread::yield();
                for (uint64_t n = 0; n < kPerThread; ++n) {
                    ScopedLatencyTimer timer(histogram, true);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != kThreads)
            std::this_thread::yield();
        go.store(true, std::memory_order_release);
        for (auto& worker : workers) worker.join();
        const auto s = histogram.SnapshotQuiescent();
        uint64_t bucket_sum = 0;
        for (const auto count : s.buckets) bucket_sum += count;
        REQUIRE_METRIC(s.eligible_count == kThreads * kPerThread);
        REQUIRE_METRIC(s.count == kThreads * (kPerThread / 16));
        REQUIRE_METRIC(bucket_sum == s.count);
        REQUIRE_METRIC(s.per_shard_sampling);
        REQUIRE_METRIC(!s.eligible_count_overflow && !s.count_overflow);
        REQUIRE_METRIC(s.sampling_interval == 16);
        REQUIRE_METRIC(s.PercentileBounds(50).available);
    }
    {
        // 原子饱和辅助函数必须在边界处保持单调，并在真正超出时设置标志。
        std::atomic<uint64_t> single{UINT64_MAX - 1};
        std::atomic<bool> single_overflow{false};
        REQUIRE_METRIC(metrics_detail::SingleWriterSaturatingIncrement(single, single_overflow) == UINT64_MAX);
        REQUIRE_METRIC(!single_overflow.load(std::memory_order_relaxed));
        REQUIRE_METRIC(metrics_detail::SingleWriterSaturatingIncrement(single, single_overflow) == UINT64_MAX);
        REQUIRE_METRIC(single_overflow.load(std::memory_order_relaxed));
        std::atomic<uint64_t> shared{UINT64_MAX - 1};
        std::atomic<bool> shared_overflow{false};
        REQUIRE_METRIC(metrics_detail::SaturatingIncrement(shared, shared_overflow) == UINT64_MAX);
        REQUIRE_METRIC(!shared_overflow.load(std::memory_order_relaxed));
        REQUIRE_METRIC(metrics_detail::SaturatingIncrement(shared, shared_overflow) == UINT64_MAX);
        REQUIRE_METRIC(shared_overflow.load(std::memory_order_relaxed));
        std::atomic<uint64_t> sum{UINT64_MAX - 2};
        std::atomic<bool> sum_overflow{false};
        metrics_detail::SaturatingAdd(sum, 2, sum_overflow);
        REQUIRE_METRIC(sum.load(std::memory_order_relaxed) == UINT64_MAX);
        REQUIRE_METRIC(!sum_overflow.load(std::memory_order_relaxed));
        metrics_detail::SaturatingAdd(sum, 1, sum_overflow);
        REQUIRE_METRIC(sum.load(std::memory_order_relaxed) == UINT64_MAX);
        REQUIRE_METRIC(sum_overflow.load(std::memory_order_relaxed));
    }
    {
        // 并发采样只能得到弱一致快照；不得用于阶段耗时外推。
        // 生产者停止并 join 后，静止快照恢复估算有效性且字段精确。
        AtomicDurationCounter duration;
        duration.SetSamplingInterval(4);
        std::atomic<bool> start{false};
        std::atomic<bool> done{false};
        std::thread writer([&] {
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
            for (uint64_t i = 0; i < 20000; ++i)
                if (duration.MarkEligible()) duration.Record(3);
            done.store(true, std::memory_order_release);
        });
        start.store(true, std::memory_order_release);
        uint64_t weak_snapshots = 0;
        bool live_validity_ok = true;
        do {
            const auto live = duration.Snapshot();
            live_validity_ok = live_validity_ok && live.weakly_consistent &&
                !live.quiescent_snapshot && !live.EstimatedTotalNsAvailable() &&
                !live.ObservedSamplingRatioAvailable();
            ++weak_snapshots;
        } while (!done.load(std::memory_order_acquire));
        writer.join();
        const auto stable = duration.SnapshotQuiescent();
        REQUIRE_METRIC(live_validity_ok);
        REQUIRE_METRIC(weak_snapshots != 0);
        REQUIRE_METRIC(!stable.weakly_consistent && stable.quiescent_snapshot);
        REQUIRE_METRIC(stable.eligible_calls == 20000);
        REQUIRE_METRIC(stable.calls == 5000);
        REQUIRE_METRIC(stable.total_ns == 15000);
        REQUIRE_METRIC(stable.EstimatedTotalNsAvailable());
        REQUIRE_METRIC(stable.ObservedSamplingRatioAvailable());
        REQUIRE_METRIC(stable.EstimatedTotalNs() == 60000);

        // 历史弱一致 Merge 不能因为当前没有生产者就被重新标成精确快照。
        AtomicDurationCounter merged_weak;
        merged_weak.SetSamplingInterval(4);
        DurationSnapshot weak_source;
        weak_source.total_ns = 30;
        weak_source.calls = 1;
        weak_source.eligible_calls = 4;
        weak_source.sampling_interval = 4;
        merged_weak.Merge(weak_source);
        const auto still_weak = merged_weak.SnapshotQuiescent();
        REQUIRE_METRIC(still_weak.weakly_consistent);
        REQUIRE_METRIC(!still_weak.quiescent_snapshot);
        REQUIRE_METRIC(!still_weak.EstimatedTotalNsAvailable());
    }
    {
        // 直方图的在线采样率同样不可从跨时点的弱一致分子/分母推导。
        AtomicLatencyHistogram histogram;
        histogram.SetSamplingInterval(4);
        std::atomic<bool> start{false};
        std::atomic<bool> done{false};
        std::thread writer([&] {
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
            for (uint64_t i = 0; i < 12000; ++i) {
                ScopedLatencyTimer timer(histogram, true);
            }
            done.store(true, std::memory_order_release);
        });
        start.store(true, std::memory_order_release);
        bool live_validity_ok = true;
        do {
            const auto live = histogram.Snapshot();
            live_validity_ok = live_validity_ok && live.weakly_consistent &&
                !live.quiescent_snapshot && !live.ObservedSamplingRatioAvailable();
        } while (!done.load(std::memory_order_acquire));
        writer.join();
        const auto stable = histogram.SnapshotQuiescent();
        REQUIRE_METRIC(live_validity_ok);
        REQUIRE_METRIC(stable.eligible_count == 12000);
        REQUIRE_METRIC(stable.count == 3000);
        REQUIRE_METRIC(stable.ObservedSamplingRatioAvailable());
        REQUIRE_METRIC(stable.ObservedSamplingRatio() == 0.25);
        REQUIRE_METRIC(stable.PercentileBounds(95).available);
    }
    {
        AtomicDurationCounter counters[40];
        constexpr uint32_t kThreads = 4;
        constexpr uint64_t kCalls = 1000;
        std::thread workers[kThreads];
        for (uint32_t t = 0; t < kThreads; ++t) {
            workers[t] = std::thread([&, t] {
                for (uint64_t n = 0; n < kCalls; ++n) {
                    const size_t index = static_cast<size_t>((n * 17 + t * 11) % 40);
                    if (counters[index].MarkEligible()) counters[index].Record(1);
                }
            });
        }
        for (auto& worker : workers) worker.join();
        uint64_t all_eligible = 0, all_calls = 0;
        for (auto& counter : counters) {
            const auto s = counter.Snapshot();
            all_eligible += s.eligible_calls;
            all_calls += s.calls;
        }
        REQUIRE_METRIC(all_eligible == kThreads * kCalls);
        REQUIRE_METRIC(all_calls == all_eligible);
    }
    {
        // 不同直方图允许有不同采样配置；每个对象的配置在启动并发计时前固定。
        AtomicLatencyHistogram every4, every8;
        every4.SetSamplingInterval(4);
        every8.SetSamplingInterval(8);
        std::thread a([&] {
            for (int i = 0; i < 100; ++i) {
                ScopedLatencyTimer timer(every4, true);
            }
        });
        std::thread b([&] {
            for (int i = 0; i < 100; ++i) {
                ScopedLatencyTimer timer(every8, true);
            }
        });
        a.join();
        b.join();
        const auto first = every4.SnapshotQuiescent();
        const auto second = every8.SnapshotQuiescent();
        REQUIRE_METRIC(first.eligible_count == 100);
        REQUIRE_METRIC(first.count == 25);
        REQUIRE_METRIC(first.sampling_interval == 4);
        REQUIRE_METRIC(second.eligible_count == 100);
        REQUIRE_METRIC(second.count == 12);
        REQUIRE_METRIC(second.sampling_interval == 8);
        REQUIRE_METRIC(!first.mixed_sampling_intervals);
        REQUIRE_METRIC(!second.mixed_sampling_intervals);
    }
    {
        // 反复创建/退出短线程后继续复用有界槽位；总 eligible 和样本数不得丢失。
        AtomicDurationCounter churn;
        churn.SetSamplingInterval(8);
        constexpr uint32_t kThreads = 256;
        constexpr uint64_t kPerThread = 64;
        for (uint32_t t = 0; t < kThreads; ++t) {
            std::thread worker([&] {
                for (uint64_t n = 0; n < kPerThread; ++n)
                    if (churn.MarkEligible()) churn.Record(5);
            });
            worker.join();
        }
        const auto s = churn.SnapshotQuiescent();
        const uint64_t expected_samples = kThreads * (kPerThread / 8);
        REQUIRE_METRIC(s.eligible_calls == kThreads * kPerThread);
        REQUIRE_METRIC(s.calls == expected_samples);
        REQUIRE_METRIC(s.total_ns == expected_samples * 5);
        REQUIRE_METRIC(s.per_shard_sampling);
    }
    {
        // TLS 分片缓存采用 512 项直接映射。大量计数器产生缓存冲突时，
        // 必须回退到目录查找且不能串写其它计数器的分片。
        AtomicDurationCounter counters[600];
        for (auto& counter : counters) counter.SetSamplingInterval(1);
        for (int pass = 0; pass < 2; ++pass) {
            for (auto& counter : counters) {
                if (counter.MarkEligible()) counter.Record(7);
            }
        }
        uint64_t eligible = 0, calls = 0, total_ns = 0;
        for (auto& counter : counters) {
            const auto snapshot = counter.SnapshotQuiescent();
            eligible += snapshot.eligible_calls;
            calls += snapshot.calls;
            total_ns += snapshot.total_ns;
            REQUIRE_METRIC(snapshot.eligible_calls == 2);
            REQUIRE_METRIC(snapshot.calls == 2);
            REQUIRE_METRIC(snapshot.total_ns == 14);
        }
        REQUIRE_METRIC(eligible == 1200 && calls == 1200 && total_ns == 8400);
    }
    {
        // 对象地址复用且 cache key 落在同一直接映射槽时，也不能命中旧分片。
        alignas(AtomicDurationCounter) std::byte storage[sizeof(AtomicDurationCounter)];
        auto* first = ::new (static_cast<void*>(storage)) AtomicDurationCounter();
        first->SetSamplingInterval(1);
        for (int i = 0; i < 3; ++i) {
            if (first->MarkEligible()) first->Record(5);
        }
        REQUIRE_METRIC(first->SnapshotQuiescent().calls == 3);
        first->~AtomicDurationCounter();

        AtomicDurationCounter intervening[511]; // 使新对象 key 与旧对象相差 512
        auto* second = ::new (static_cast<void*>(storage)) AtomicDurationCounter();
        second->SetSamplingInterval(1);
        for (int i = 0; i < 4; ++i) {
            if (second->MarkEligible()) second->Record(9);
        }
        const auto reused = second->SnapshotQuiescent();
        REQUIRE_METRIC(reused.eligible_calls == 4);
        REQUIRE_METRIC(reused.calls == 4);
        REQUIRE_METRIC(reused.total_ns == 36);
        second->~AtomicDurationCounter();
    }
    {
        // 直方图使用独立类型缓存；相同地址复用且映射槽冲突时也不能沿用旧分片。
        alignas(AtomicLatencyHistogram) std::byte storage[sizeof(AtomicLatencyHistogram)];
        auto* first = ::new (static_cast<void*>(storage)) AtomicLatencyHistogram();
        first->SetSamplingInterval(1);
        for (int i = 0; i < 2; ++i) {
            ScopedLatencyTimer timer(*first, true);
        }
        REQUIRE_METRIC(first->SnapshotQuiescent().count == 2);
        first->~AtomicLatencyHistogram();

        AtomicLatencyHistogram intervening[511];
        auto* second = ::new (static_cast<void*>(storage)) AtomicLatencyHistogram();
        second->SetSamplingInterval(1);
        for (int i = 0; i < 5; ++i) {
            ScopedLatencyTimer timer(*second, true);
        }
        const auto reused = second->SnapshotQuiescent();
        REQUIRE_METRIC(reused.eligible_count == 5);
        REQUIRE_METRIC(reused.count == 5);
        second->~AtomicLatencyHistogram();
    }
    {
        // 同时活跃线程超过 128 个独立槽位后，额外线程进入共享 overflow 槽。
        // 每个线程恰好贡献 8 次 eligible；普通槽与溢出槽各自的总次数均为 8 的倍数，
        // 因此无论溢出线程之间如何交错，最终样本数都应恰好等于线程数。
        AtomicDurationCounter overflow;
        overflow.SetSamplingInterval(8);
        constexpr uint32_t kThreads = 160;
        constexpr uint64_t kPerThread = 8;
        std::atomic<uint32_t> ready{0};
        std::atomic<bool> go{false};
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        for (uint32_t i = 0; i < kThreads; ++i) {
            workers.emplace_back([&] {
                if (overflow.MarkEligible()) overflow.Record(23);
                ready.fetch_add(1, std::memory_order_release);
                while (!go.load(std::memory_order_acquire))
                    std::this_thread::yield();
                for (uint64_t n = 1; n < kPerThread; ++n) {
                    if (overflow.MarkEligible()) overflow.Record(23);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != kThreads)
            std::this_thread::yield();
        go.store(true, std::memory_order_release);
        for (auto& worker : workers) worker.join();
        const auto s = overflow.SnapshotQuiescent();
        REQUIRE_METRIC(s.eligible_calls == kThreads * kPerThread);
        REQUIRE_METRIC(s.calls == kThreads);
        REQUIRE_METRIC(s.total_ns == kThreads * 23);
        REQUIRE_METRIC(s.max_ns == 23);
        REQUIRE_METRIC(s.per_shard_sampling);
        REQUIRE_METRIC(s.shared_sampling_slot);
        REQUIRE_METRIC(!s.eligible_calls_overflow && !s.calls_overflow);
    }
    return 0;
}
