// ============================================================================
// 文件: src/compare_avx2_msvc.cpp
// 模块: SIMD 运行时分派（MSVC AVX2 键比较独立编译单元，阶段 7.3 / P4-2）
// 职责: 提供 AVX2 探测 + user key 字典序向量化比较，供 memtable 热点分派。
//
// 与 GCC/Clang 的函数级 target 属性等价：CMake 仅对本单元开启 /arch:AVX2，
// 库其余部分保持基线指令集。是否使用由 flat_memtable.h 中
// CompareInternalFast 的运行时分派决定，无 AVX2 的 CPU 自动降级。
// 算法与头文件内 GCC 版本逐行一致，比较语义不变。
//
// 原理: MSVC 的 /arch 只能整编译单元生效，主库加全局 /arch:AVX2 会让
//   老 CPU 直接非法指令崩溃；独立单元 + 运行时 CPUID（含 XCR0 检查）
//   保证只在确认支持的机器上执行 AVX2 指令。
// 性能相关: 长公共前缀键一次比 32 字节，显著加速 memtable 二分查找/归并。
// 注意事项: LSM_DISABLE_AVX2_COMPARE 可编译期剔除本实现（回退标量）。
// ============================================================================
// 条件编译: 仅 MSVC x64 且未显式禁用时才有内容。
#if defined(_MSC_VER) && defined(_M_X64) && !defined(LSM_DISABLE_AVX2_COMPARE)

#include <cstdint>
#include <cstring>
#include <immintrin.h>

#include "lsm/flat_memtable.h"

namespace lsm {

// 功能: 探测 CPU + OS 是否真正可执行 AVX2 指令。
// 原理: 三步缺一不可——①CPUID leaf 7 EBX bit 5＝CPU 有 AVX2；
//   ②leaf 1 ECX 的 OSXSAVE(bit 27)/AVX(bit 28)＝OS 支持 XSAVE；
//   ③XCR0 bits 1/2（掩码 0x6）＝OS 上下文切换会保存 SSE/AVX 寄存器态。
//   只查 CPU 位不查 XCR0，在老 OS/虚拟机上会 #UD 崩溃。
// 返回: true=可安全走 AVX2 路径。线程安全: 纯查询，上层只调一次缓存。
bool CompareAvx2Probe() noexcept {
    int regs[4] = {0, 0, 0, 0};   // CPUID 输出：EAX/EBX/ECX/EDX
    // CPUID leaf 7, subleaf 0: EBX bit 5 = AVX2
    __cpuidex(regs, 7, 0);
    if ((regs[1] & (1 << 5)) == 0) return false;
    // OS 必须启用 XSAVE 且保存 YMM 状态（XCR0 bits 1/2）。
    __cpuid(regs, 1);
    const bool osxsave = (regs[2] & (1 << 27)) != 0;
    const bool avx     = (regs[2] & (1 << 28)) != 0;
    if (!osxsave || !avx) return false;
    const unsigned long long xcr0 = _xgetbv(0);
    return (xcr0 & 0x6) == 0x6;   // 0x6 = XCR0 的 SSE 位|AVX 位，须同时置位
}

// 功能: user key 无符号字典序比较（AVX2 加速版）。
// 原理: 每轮装载双方 32 字节做逐字节相等比较，movemask 得到相等位图；
//   全 1 说明本段相等继续前进，否则第一个 0 位（ctz）即首个差异字节，
//   按 unsigned char 差值定序——与 memcmp 语义一致。长公共前缀键
//   一次比 32 字节，远快于逐字节标量循环。
// 参数: ua/ub 两个 user key。返回: <0 / 0 / >0（字典序）。
// 线程安全: 纯函数，可并发。
// 注意: 本单元整体开 /arch:AVX2（MSVC 无函数级 target）；
//   调用前必须已通过 CompareAvx2Probe（见 CompareInternalFast 分派）。
int CompareUserKeysAvx2(const Slice& ua, const Slice& ub) noexcept {
    const size_t n = ua.size() < ub.size() ? ua.size() : ub.size();   // 公共长度
    size_t i = 0;
    // 主循环: 按 32 字节段比较公共长度部分，遇差异立即返回；不足 32B 退出。
    while (n - i >= 32) {
        const __m256i va = _mm256_loadu_si256(
            reinterpret_cast<const __m256i*>(ua.data() + i));
        const __m256i vb = _mm256_loadu_si256(
            reinterpret_cast<const __m256i*>(ub.data() + i));
        // cmpeq 逐字节相等→0xFF；movemask 取每字节最高位拼成 32 位位图。
        const uint32_t mask = static_cast<uint32_t>(
            _mm256_movemask_epi8(_mm256_cmpeq_epi8(va, vb)));
        // 分支: 位图非全 1 → 本段有差异；~mask 的最低置位（ctz）即首个
        // 差异字节下标，按无符号字节差定序。
        if (mask != 0xFFFFFFFFu) {
            const int idx = LSM_CountTrailingZeros32(~mask);
            return static_cast<int>(static_cast<uint8_t>(ua.data()[i + idx])) -
                static_cast<int>(static_cast<uint8_t>(ub.data()[i + idx]));
        }
        i += 32;
    }
    // 尾部不足 32 字节用 memcmp 收尾；有差异即定序。
    if (i < n) {
        const int r = std::memcmp(ua.data() + i, ub.data() + i, n - i);
        if (r != 0) return r;
    }
    // 公共前缀全等: 短者排前（字典序）。
    if (ua.size() < ub.size()) return -1;
    if (ua.size() > ub.size()) return 1;
    return 0;
}

} // namespace lsm

#endif // MSVC x64 && !LSM_DISABLE_AVX2_COMPARE