// ============================================================================
// 文件: benchmarks/bench_crc32c.cpp
// 模块: CRC32C 软硬件后端吞吐基准（lsm_bench_crc32c）
// 职责: 对比软件查表实现与 SSE4.2 硬件指令实现的 CRC32C 吞吐：
//       大块场景（16MiB 缓冲）测带宽上限，小记录场景（200B×1000 条）
//       模拟 WAL 逐记录校验的真实调用形态。
//
// 设计要点:
//   - 运行时 CPUID 分派：HardwareAvailable() 检测 SSE4.2；主库不加全局
//     /arch，硬件实现放独立编译单元局部开指令集，老 CPU 自动回退软件。
//   - 预热若干轮再计时：排除冷缓存/分支预测器未训练的干扰。
//   - volatile sink 吸收校验和：防止编译器把纯计算循环优化掉。
//   - 结束恢复 kAuto：不污染进程内后续默认分派行为。
// 性能相关: WAL 每条记录、SST 每块 trailer 都要算 CRC32C，
//           硬件加速直接降低写路径与读校验的 CPU 开销。
// 注意事项: LSM_CRC_BACKEND 环境变量可强制指定后端（见 crc32c.h）。
// ============================================================================
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <vector>
#include "lsm/crc32c.h"

// 单调时钟。
using Clock = std::chrono::steady_clock;

// 功能: 返回自 t0 起经过的秒数。
static double SecsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

// 功能: 入口。大块带宽测试 + WAL 小记录场景测试，软件/硬件各测一遍。
// 返回: 恒 0。
int main() {
    std::printf("=== CRC32C benchmark ===\n");
    std::printf("Hardware available: %s\n\n",
                lsm::CRC32C::HardwareAvailable() ? "yes" : "no");

    constexpr size_t SZ = 16ull * 1024 * 1024;  // 16MiB：远超 L2/L3，测内存带宽级吞吐
    constexpr int ITERS = 20;                   // 20 轮 × 16MiB = 320MiB，计时秒级稳定
    std::string data(SZ, '\0');
    std::mt19937_64 rng(42);                    // 固定种子：数据可复现
    // 循环: 按 8 字节填随机数据（避免全零数据的特殊模式）。
    for (size_t i = 0; i < SZ; i += 8) {
        uint64_t v = rng();
        std::memcpy(data.data() + i, &v, 8);
    }
    // volatile 吸收结果：防止编译器删除无副作用的计算循环。
    volatile uint32_t sink = 0;

    // 软件后端：预热 2 轮（训练分支预测/暖缓存）后计时 20 轮。
    lsm::CRC32C::Configure(lsm::CRC32C::Backend::kSoftware);
    for (int i = 0; i < 2; ++i) sink ^= lsm::CRC32C::Compute(data.data(), SZ);
    auto t0 = Clock::now();
    for (int i = 0; i < ITERS; ++i) sink ^= lsm::CRC32C::Compute(data.data(), SZ);
    double sw_s = SecsSince(t0);
    if (!(sw_s > 0.0) || !std::isfinite(sw_s)) {
        std::fprintf(stderr, "CRC32C software duration unavailable\n");
        return 1;
    }
    std::printf("[software] %.3f s  %.2f GB/s\n", sw_s, (double)SZ * ITERS / sw_s / 1e9);

    // 分支: 仅当 CPU 支持 SSE4.2 才测硬件后端并计算加速比。
    if (lsm::CRC32C::HardwareAvailable()) {
        lsm::CRC32C::Configure(lsm::CRC32C::Backend::kHardware);
        // 同样预热 2 轮 + 计时 20 轮，口径与软件组一致。
        for (int i = 0; i < 2; ++i) sink ^= lsm::CRC32C::Compute(data.data(), SZ);
        t0 = Clock::now();
        for (int i = 0; i < ITERS; ++i) sink ^= lsm::CRC32C::Compute(data.data(), SZ);
        double hw_s = SecsSince(t0);
        if (!(hw_s > 0.0) || !std::isfinite(hw_s)) {
            std::fprintf(stderr, "CRC32C hardware duration unavailable\n");
            return 1;
        }
        double hw_gbs = (double)SZ * ITERS / hw_s / 1e9;
        std::printf("[hardware] %.3f s  %.2f GB/s  (speedup %.2fx)\n",
                    hw_s, hw_gbs, sw_s / hw_s);
    }

    // 小记录场景：200 字节 ≈ 一条 WAL 记录（键+值+头）的典型尺寸。
    // 小块时每次调用的固定开销（函数分派/尾部处理）占比升高，
    // 与 16MiB 大块带宽是两个不同的性能维度。
    std::printf("\n[WAL scenario: 200-byte records]\n");
    std::vector<std::string> recs;
    // 循环: 预生成 1000 条随机记录，测量循环复用，排除生成开销。
    for (int i = 0; i < 1000; ++i) {
        std::string r(200, '\0');
        for (auto& ch : r) ch = static_cast<char>(rng() & 0xFF);
        recs.push_back(std::move(r));
    }

    // 测量闭包：指定后端 → 预热 3 遍 → 计时 500 遍（共 50 万次调用）。
    auto bench = [&](lsm::CRC32C::Backend b, const char* name) -> bool {
        lsm::CRC32C::Configure(b);
        for (int w = 0; w < 3; ++w)
            for (auto& r : recs) sink ^= lsm::CRC32C::Compute(r.data(), r.size());

        constexpr int REPS = 500;   // 500×1000=50 万次：小调用需大样本才稳定
        auto t = Clock::now();
        // 双层循环: 每遍扫全部记录，逐条 Compute（模拟 WAL 逐记录校验）。
        for (int k = 0; k < REPS; ++k)
            for (auto& r : recs) sink ^= lsm::CRC32C::Compute(r.data(), r.size());
        double s = SecsSince(t);
        if (!(s > 0.0) || !std::isfinite(s)) return false;
        double ops = (double)recs.size() * REPS;
        // 输出带宽（ops×200B）与调用速率 Mops/s 两个口径。
        std::printf("  [%s] %.3f s  %.2f GB/s  %.2f Mops/s\n",
                    name, s, ops * 200 / s / 1e9, ops / s / 1e6);
        return true;
    };
    if (!bench(lsm::CRC32C::Backend::kSoftware, "software")) return 1;
    if (lsm::CRC32C::HardwareAvailable() &&
        !bench(lsm::CRC32C::Backend::kHardware, "hardware")) return 1;

    // 恢复自动分派，不影响后续（本进程内）默认行为。
    lsm::CRC32C::Configure(lsm::CRC32C::Backend::kAuto);
    (void)sink;
    return 0;
}
