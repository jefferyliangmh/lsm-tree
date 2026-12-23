// ============================================================================
// 文件: benchmarks/bench_hash_avx2.cpp
// 模块: Bloom 哈希批量计算基准（lsm_bench_hash_avx2）
// 职责: 对比标量软件实现与 AVX2 4 路并行实现的 BloomHash 批量吞吐
//       （100 万个 32 字节随机键），评估建 Bloom filter 时的哈希加速收益。
//
// 设计要点:
//   - HashBatch 接口: 一次传入键指针/长度数组，AVX2 实现 4 键交错并行，
//     摊薄单键调用开销并利用指令级并行。
//   - 运行时 CPUID 分派：AVX2Available() 检测；SIMD 实现在独立编译单元
//     局部开 /arch:AVX2，主库不加全局 arch，老 CPU 自动回退标量。
//   - 预热 1 遍后计时 10 遍；输出 GB/s（字节带宽）与 Mkey/s（键速率）。
//   - 结束恢复 kAuto，不污染默认分派。
// 性能相关: 建 SST 时每键都要算 Bloom 哈希，批量加速直接缩短 flush/
//           compaction 的建表时间。
// 注意事项: LSM_HASH_BACKEND 环境变量可强制指定后端（见 hash_avx2.h）。
// ============================================================================
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <vector>
#include "lsm/hash_avx2.h"

// 单调时钟。
using Clock = std::chrono::steady_clock;

// 功能: 返回自 t0 起经过的秒数。
static double SecsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

// 功能: 入口。预生成键数组后分别测标量与 AVX2 批量哈希吞吐。
// 返回: 恒 0。
int main() {
    std::printf("=== BloomHash AVX2 benchmark ===\n");
    std::printf("AVX2 available: %s\n\n",
                lsm::BloomHash::AVX2Available() ? "yes" : "no");

    constexpr size_t N = 1000000;   // 100 万键：批量口径，摊薄计时噪声
    constexpr size_t KEYLEN = 32;   // 32 字节：典型用户键长度，AVX2 一轮 32B

    std::vector<std::string> storage(N);
    std::mt19937_64 rng(42);        // 固定种子：数据可复现
    // 循环: 生成 N 个随机键（逐字节随机，避免规律数据）。
    for (auto& s : storage) {
        s.resize(KEYLEN);
        for (size_t j = 0; j < KEYLEN; ++j)
            s[j] = static_cast<char>(rng() & 0xFF);
    }
    // 预构建指针/长度数组：HashBatch 的输入形态，测量循环零准备开销。
    std::vector<const char*> ptrs(N);
    std::vector<size_t> lens(N, KEYLEN);
    for (size_t i = 0; i < N; ++i) ptrs[i] = storage[i].data();

    std::vector<uint64_t> hashes(N);   // 输出缓冲复用，避免测量中分配

    // 测量闭包：指定后端 → 预热 1 遍 → 计时 10 遍全量批哈希。
    auto bench = [&](lsm::BloomHash::Backend b, const char* name) -> bool {
        lsm::BloomHash::Configure(b);
        lsm::BloomHash::HashBatch(ptrs.data(), lens.data(), N, hashes.data());

        constexpr int REPS = 10;   // 10×100 万键：秒级计时，足够稳定
        auto t = Clock::now();
        // 循环: 每遍一次 HashBatch 处理全部 N 键（批量接口口径）。
        for (int r = 0; r < REPS; ++r)
            lsm::BloomHash::HashBatch(ptrs.data(), lens.data(), N, hashes.data());
        double s = SecsSince(t);
        if (!(s > 0.0) || !std::isfinite(s)) return false;
        double total = static_cast<double>(N) * REPS * KEYLEN;
        // 双口径输出：字节带宽 GB/s 与键速率 Mkey/s。
        std::printf("[%-20s] %.3f s  %.2f GB/s  %.2f Mkey/s\n",
                    name, s, total / s / 1e9,
                    static_cast<double>(N) * REPS / s / 1e6);
        return true;
    };

    if (!bench(lsm::BloomHash::Backend::kSoftware, "software-scalar")) return 1;
    // 分支: 仅当 CPU 支持 AVX2 才测 4 路并行实现。
    if (lsm::BloomHash::AVX2Available() &&
        !bench(lsm::BloomHash::Backend::kAVX2, "avx2-4way")) return 1;

    // 恢复自动分派。
    lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAuto);
    return 0;
}
