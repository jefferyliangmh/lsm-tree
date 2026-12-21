// ============================================================================
// 文件: tests/test_metrics.cpp
// 模块: 测量基础设施单元测试
// 职责: 守护固定桶直方图边界、最近秩百分位、采样分母与弱一致快照口径。
// ============================================================================
#include "lsm/metrics.h"

#include <cassert>
#include <cstdint>
#include <limits>

int main() {
    using namespace lsm;
    {
        AtomicLatencyHistogram histogram;
        auto empty = histogram.Snapshot();
        assert(empty.count == 0);
        assert(empty.PercentileNs(50) == 0);
        histogram.Record(0);
        histogram.Record(1);
        histogram.Record(2);
        histogram.Record(3);
        histogram.Record(4);
        histogram.Record(std::numeric_limits<uint64_t>::max());
        const auto s = histogram.Snapshot();
        assert(s.count == 6);
        assert(s.total_ns == 1 + 2 + 3 + 4 + std::numeric_limits<uint64_t>::max());
        const auto p0 = s.PercentileBounds(0);
        assert(p0.available);
        assert(p0.rank == 1);
        assert(p0.lower_bound_ns == 0 && p0.upper_bound_ns == 1);
        assert(s.PercentileNs(0) == 1);
        const auto p100 = s.PercentileBounds(100);
        assert(p100.available);
        assert(p100.rank == 6);
        assert(p100.lower_bound_ns == (uint64_t{1} << 63));
        assert(p100.upper_bound_ns == std::numeric_limits<uint64_t>::max());
        assert(s.PercentileNs(100) == std::numeric_limits<uint64_t>::max());
        assert(s.weakly_consistent);
        const auto p50 = s.PercentileBounds(50);
        assert(p50.available);
        assert(p50.rank == 3);
        assert(p50.lower_bound_ns == 2 && p50.upper_bound_ns == 3);
        assert(s.PercentileNs(50) == 3);
        assert(s.max_ns == std::numeric_limits<uint64_t>::max());
    }
    {
        AtomicLatencyHistogram histogram;
        for (int i = 0; i < 100; ++i) {
            ScopedLatencyTimer timer(histogram, true, 64);
        }
        const auto s = histogram.Snapshot();
        assert(s.eligible_count == 100);
        assert(s.count == 1); // 第 64 个 eligible 调用被采样
        assert(s.sampling_interval == 64);
        assert(s.ObservedSamplingRatio() == 0.01);
        assert(s.weakly_consistent);
    }
    {
        AtomicLatencyHistogram histogram;
        AtomicDurationCounter duration;
        duration.Record(10);
        duration.Record(30);
        const auto d = duration.Snapshot();
        assert(d.calls == 2 && d.total_ns == 40 && d.max_ns == 30);
        AtomicDurationCounter merged;
        merged.Merge(d);
        const auto m = merged.Snapshot();
        assert(m.calls == 2 && m.total_ns == 40 && m.max_ns == 30);
    }
    {
        AtomicLatencyHistogram histogram;
        {
            ScopedLatencyTimer disabled(histogram, false, 1);
        }
        const auto s = histogram.Snapshot();
        assert(s.eligible_count == 0);
        assert(s.count == 0);
    }
    return 0;
}
