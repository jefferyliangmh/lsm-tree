// ============================================================================
// 文件: src/metrics.cpp
// 模块: 引擎级 I/O 计数器（进程级静态定义）
// 职责: 为 EngineCounters 的静态原子成员提供唯一定义（声明在 metrics.h）。
//
// 设计要点:
//   - 进程级而非单库级: TableReader 不持有 DB 指针，块读计数只能记在
//     全局静态上；多 DB 并发时计数混在一起，基准程序每轮前 Reset。
//   - 全部 relaxed 原子累加: 纯观测用途，不参与正确性判定，不需要同步
//     语义，热点读路径上开销最小。
// 性能相关: 这些计数是读放大（block_reads）、缓存命中率（hits/reads）与
//           预取收益（prefetch_*）的度量来源。
// 注意事项: 单位——*_bytes 为字节，其余为块数/次数；零初始化保证首轮
//           基准无需显式 Reset 也从零开始。
// ============================================================================
#include "lsm/metrics.h"

namespace lsm {

    // 磁盘块读次数（不含缓存命中）；读放大的分子。
    std::atomic<uint64_t> EngineCounters::block_reads{ 0 };
    // 磁盘块读累计字节数。
    std::atomic<uint64_t> EngineCounters::block_read_bytes{ 0 };
    // block cache 命中次数；与 block_reads 合并计算命中率。
    std::atomic<uint64_t> EngineCounters::block_cache_hits{ 0 };
    // 迭代器预取的数据块数（PrefetchDataBlocks，随机读转顺序读的收益度量）。
    std::atomic<uint64_t> EngineCounters::prefetch_blocks{ 0 };
    // 预取累计字节数。
    std::atomic<uint64_t> EngineCounters::prefetch_bytes{ 0 };
    // Iterator 直接同步读取请求与返回字节；预读窗口按一次请求计，避免伪装成逐块 I/O。
    std::atomic<uint64_t> EngineCounters::iterator_direct_read_calls{ 0 };
    std::atomic<uint64_t> EngineCounters::iterator_direct_read_bytes{ 0 };

} // namespace lsm
