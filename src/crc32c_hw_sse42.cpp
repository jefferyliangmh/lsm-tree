// ============================================================================
// 文件: src/crc32c_hw_sse42.cpp
// 模块: SIMD 运行时分派（MSVC 硬件 CRC32C 独立编译单元，阶段 7.1 / P4-1）
// 职责: 提供 CPUID 探测 + SSE4.2 crc32 指令实现，供 crc32c.h 分派调用。
//
// 本文件只包含 SSE4.2 CRC32C 的编译期代码与 CPU 能力检测；是否使用由
// crc32c.h 的运行时分派（SlowResolve + LSM_CRC_BACKEND）决定。
// 在 CMakeLists.txt 中仅对本单元开启 MSVC 的 SSE4.2 代码生成，
// 库的其余部分保持基线指令集，旧 CPU 上仍可运行（自动降级软件路径）。
//
// 原理: 为什么独立编译单元——MSVC 没有 GCC 的函数级 target 属性，
//   /arch 只能整单元生效；若给主库加全局 arch，老 CPU 一启动就可能
//   执行非法指令。把 SIMD 代码隔离到本单元 + 运行时 CPUID 探测，
//   才能同时拿到新 CPU 的速度与老 CPU 的可移植性。
// 注意事项: LSM_CRC_BACKEND=software/hardware 可强制指定后端（A/B 基准）；
//   CRC32C 的初/终值异或属磁盘格式契约（WAL/SST 校验），禁止改动。
// ============================================================================
// 条件编译: 仅 MSVC + x86/x64 且未显式禁用硬件 CRC 时才有内容；
// 其他工具链走 crc32c.h 内的 GCC/Clang target 属性版本。
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86)) && \
    !defined(LSM_DISABLE_HW_CRC)

#include <cstdint>
#include <cstring>
#include <intrin.h>
#include <nmmintrin.h>

#include "lsm/crc32c.h"

namespace lsm {

// 功能: CPUID 探测 CPU 是否支持 SSE4.2（含 crc32 指令）。
// 原理: CPUID leaf 1 的 ECX bit 20 即 SSE4.2 特性位（Intel/AMD 手册定义）；
//   运行时判定与编译期是否生成指令解耦，是老 CPU 安全回退的依据。
// 返回: true=可用硬件路径。线程安全: 纯查询；上层用 magic static 只调一次。
bool CRC32C::HardwareProbe() noexcept {
    int regs[4] = {0, 0, 0, 0};   // CPUID 输出：EAX/EBX/ECX/EDX
    __cpuid(regs, 1);
    // ECX bit 20 = SSE4.2
    return (regs[2] & (1 << 20)) != 0;
}

// 功能: 硬件 CRC32C——SSE4.2 crc32 指令按机器字消化数据。
// 原理: x86-64 主循环每次 8 字节（_mm_crc32_u64），余量按 4、1 字节收尾；
//   单条 crc32 指令完成查表法 8 轮的工作，比软件快数倍。
//   注意: 本实现是单链串行——每条 crc32 依赖上一条的结果（约 3 周期
//   延迟链）；「3 路并行 crc32 分段计算再合并」的流水线优化是后续
//   扩展点，当前代码未实现，勿按并行理解。
//   memcpy 装载避免未对齐/严格别名 UB，编译器会优化成裸 load。
// 参数: init 前段 CRC（续算用）；data/n 待校验字节。返回: 累计 CRC32C。
// 线程安全: 纯函数，可并发；调用前提是 HardwareProbe 已确认支持。
// 注意: 结果与软件查表路径逐位一致（有回归守护）；初/终值取反是标准
//   CRC 流程，也是磁盘格式契约的一部分，禁止改动。
uint32_t CRC32C::ComputeHardware(uint32_t init, const char* data, size_t n) noexcept {
    uint32_t crc = init ^ 0xFFFFFFFFu;   // 标准 CRC：初值取反

#if defined(_M_X64)
    // 主循环: 8 字节一步直到不足 8 字节；32 位 x86 无 64 位 crc32 变体，
    // 整段不编译（走下方 4+1 字节路径）。
    while (n >= 8) {
        uint64_t v;
        std::memcpy(&v, data, 8);
        crc = static_cast<uint32_t>(_mm_crc32_u64(crc, v));
        data += 8;
        n -= 8;
    }
#endif

    // 余量: 先 4 字节（若有）。
    if (n >= 4) {
        uint32_t v;
        std::memcpy(&v, data, 4);
        crc = _mm_crc32_u32(crc, v);
        data += 4;
        n -= 4;
    }

    // 收尾循环: 最后 0..3 字节逐个消化，n==0 终止。
    while (n > 0) {
        crc = _mm_crc32_u8(crc, static_cast<uint8_t>(*data));
        ++data;
        --n;
    }

    return crc ^ 0xFFFFFFFFu;   // 标准 CRC：结果取反
}

} // namespace lsm

#endif // MSVC x86/x64 && !LSM_DISABLE_HW_CRC