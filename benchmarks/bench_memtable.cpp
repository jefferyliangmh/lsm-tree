// ============================================================================
// 文件: benchmarks/bench_memtable.cpp
// 模块: memtable 点查/插入微观基准（lsm_bench_memtable）
// 职责: 对比两种 memtable 实现的插入与点查性能：
//       kSkipList（指针跳跃表，O(log n) 插入）vs
//       kAppendOnlySimd（arena 追加 + 分段排序，点查走无分支二分 + SIMD 键比较）。
//
// 设计要点:
//   - 单线程微观口径：不经过 DB/WAL/磁盘，只测内存结构本身。
//   - 键为随机整数转字符串（范围 0..2n，允许重复键，模拟真实覆盖写），
//     插入 seq 从 1 递增；查询用快照 seq=n+1，保证能看到全部已写入版本。
//   - 命令行: [n=20000]（下限 100，防退化测量）。
// 性能相关: 输出 insert/get 的 ms 与 ops/s、命中数、内存占用，
//           用于评估 memtable 结构选型的 CPU/内存代价。
// 注意事项: 固定 RNG 种子 1，两次 Run 使用同一键序列，结果可复现可对比。
// ============================================================================
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <string>
#include <vector>
#include "lsm/memtable.h"

// 功能: 返回自 t0 起经过的毫秒数（double）。
static double MsSince(std::chrono::steady_clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(
        std::chrono::steady_clock::now() - t0).count();
}

// 功能: 对指定 memtable 类型跑一轮插入 + 点查并打印结果。
// 参数: type=memtable 实现; n=键数; keys=预生成的随机键序列（两种实现共用）。
static void Run(lsm::MemTableType type, int n, const std::vector<int>& keys) {
    lsm::MemTable table(type);
    auto t0 = std::chrono::steady_clock::now();
    // 循环: 插入 n 条记录；seq=i+1 单调递增（internal_key 排序要求
    // 同 user_key 新版本 seq 更大），重复键形成多版本链。
    for (int i = 0; i < n; ++i) {
        table.Add(static_cast<uint64_t>(i + 1), std::to_string(keys[i]),
            "value-" + std::to_string(i), lsm::ValueType::kValue);
    }
    const double insert_ms = MsSince(t0);
    int hits = 0;
    t0 = std::chrono::steady_clock::now();
    // 循环: 按插入顺序点查每个键；快照 seq=n+1 大于所有写入 seq，
    // 因此每个键都应命中其最新版本（hits 应等于 n）。
    for (int i = 0; i < n; ++i) {
        auto r = table.Get(std::to_string(keys[i]), static_cast<uint64_t>(n + 1));
        hits += r.found ? 1 : 0;
    }
    const double get_ms = MsSince(t0);
    std::printf("%-18s n=%d insert=%.1f ms (%.0f ops/s) get=%.1f ms (%.0f ops/s) hits=%d mem=%zu\n",
        lsm::MemTableTypeName(type), n, insert_ms, n * 1000.0 / insert_ms,
        get_ms, n * 1000.0 / get_ms, hits, table.MemoryUsage());
}

// 功能: 入口。生成随机键序列后依次测 SkipList 与 AppendOnlySimd。
// 参数: argv[1]=键数（默认 20000，下限 100）。 返回: 恒 0。
int main(int argc, char** argv) {
    int n = 20000;                       // 默认 2 万键：微观基准量级，秒级完成
    if (argc > 1) n = std::atoi(argv[1]);
    if (n < 100) n = 100;                // 下限防御：太小的 n 测不出结构差异
    std::mt19937 rng(1);                 // 固定种子：跨实现/跨运行可复现
    std::uniform_int_distribution<int> dist(0, n * 2);  // 键域 2n：约 40% 重复键
    std::vector<int> keys(n);
    // 循环: 预生成键序列，插入与查询共用，排除生成开销干扰。
    for (int i = 0; i < n; ++i) keys[i] = dist(rng);
    std::printf("memtable point-lookup comparison\n");
    Run(lsm::MemTableType::kSkipList, n, keys);
    Run(lsm::MemTableType::kAppendOnlySimd, n, keys);
    return 0;
}
