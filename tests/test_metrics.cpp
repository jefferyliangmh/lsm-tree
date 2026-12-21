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
        assert(s.PercentileNs(0) == 1);
        assert(s.PercentileNs(100) == std::numeric_limits<uint64_t>::max());
        assert(s.PercentileNs(50) >= 3);
        assert(s.max_ns == std::numeric_limits<uint64_t>::max());
    }
    {
        AtomicLatencyHistogram histogram;
        for (int i = 0; i < 100; ++i) {
            ScopedLatencyTimer timer(histogram, true, 64);
        }
        const auto s = histogram.Snapshot();
        assert(s.eligible_count == 100);
        assert(s.count <= s.eligible_count);
        assert(s.sampling_interval == 64);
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
