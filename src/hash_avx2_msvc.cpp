// ============================================================================
// 文件: src/hash_avx2_msvc.cpp
// 模块: SIMD 运行时分派（MSVC AVX2 Bloom 哈希独立编译单元，阶段 7.2 / P4-2）
// 职责: 提供 AVX2 探测 + XXH64 批量哈希（4 路收尾混淆向量化），供 Bloom
//   filter 构建/探测热点分派调用。
//
// 与 GCC/Clang 的函数级 target 属性等价：CMake 仅对本单元开启 /arch:AVX2，
// 库其余部分保持基线指令集。是否使用由 hash_avx2.h 的运行时分派
// （SlowResolve + LSM_HASH_BACKEND）决定，无 AVX2 的 CPU 自动降级标量。
// 算法与头文件内 GCC 版本逐行一致（含 AVX2 64 位乘法模拟），
// 正确性由 lsm_hash_test 的 AVX2/标量逐位一致性用例保证。
//
// 原理: MSVC /arch 只能整单元生效，主库加全局 /arch:AVX2 会让老 CPU
//   非法指令崩溃；独立单元 + 运行时 CPUID（含 XCR0 检查）保证可移植。
//   LSM_HASH_BACKEND=software/avx2 环境变量可强制指定（A/B 基准）。
// 注意事项: LSM_DISABLE_AVX2_HASH 可编译期剔除；哈希结果参与 Bloom 位
//   选择，必须与标量路径逐位一致，否则误判率失控。
// ============================================================================
// 条件编译: 仅 MSVC x64 且未显式禁用时才有内容。
#if defined(_MSC_VER) && defined(_M_X64) && !defined(LSM_DISABLE_AVX2_HASH)

#include <cstdint>
#include <immintrin.h>
#include <intrin.h>

#include "lsm/hash_avx2.h"

namespace lsm {

// 功能: 探测 CPU + OS 是否真正可执行 AVX2 指令（与 compare 单元同款三步检查）。
// 原理: ①CPUID leaf 7 EBX bit 5＝CPU 有 AVX2；②OSXSAVE/AVX 位＝OS 支持
//   XSAVE；③XCR0 bits 1/2（0x6）＝OS 会保存 SSE/AVX 寄存器态。缺任一项
//   执行 AVX 指令都会 #UD，必须运行时全查。
// 返回: true=可走 AVX2。线程安全: 纯查询，上层 magic static 只调一次。
bool BloomHash::AVX2Probe() noexcept {
    int regs[4] = {0, 0, 0, 0};   // CPUID 输出：EAX/EBX/ECX/EDX
    // CPUID leaf 7, subleaf 0: EBX bit 5 = AVX2
    __cpuidex(regs, 7, 0);
    if ((regs[1] & (1 << 5)) == 0) return false;
    // OS 必须启用 XSAVE 且保存 YMM 状态（XCR0 bits 1/2），否则 AVX 指令会 #UD。
    __cpuid(regs, 1);
    const bool osxsave = (regs[2] & (1 << 27)) != 0;
    const bool avx     = (regs[2] & (1 << 28)) != 0;
    if (!osxsave || !avx) return false;
    const unsigned long long xcr0 = _xgetbv(0);
    return (xcr0 & 0x6) == 0x6;   // 0x6 = XCR0 的 SSE 位|AVX 位，须同时置位
}

// AVX2 64 位乘法模拟：_mm256_mullo_epi64 需要 AVX512VL+DQ，
// 用 AVX2 原生 32×32 无符号乘法组合出低 64 位，与标量结果完全一致。
// 原理: 拆 a = ahi·2^32 + alo（b 同理），则
//   lo64(a*b) = alo*blo + ((alo*bhi + ahi*blo) << 32)
//   ahi*bhi 项只影响高 64 位，可直接丢弃——这正是「取低 64 位」
//   与标量 uint64 乘法逐位一致的原因。
// 参数: a/b 各 4 个 64 位通道。返回: 各通道乘积低 64 位。纯函数，可并发。
static inline __m256i LSM_MulloEpi64AVX2(__m256i a, __m256i b) {
    const __m256i mask = _mm256_set1_epi64x(0xFFFFFFFFLL);   // 低 32 位掩码
    __m256i alo = _mm256_and_si256(a, mask);
    __m256i blo = _mm256_and_si256(b, mask);
    __m256i ahi = _mm256_srli_epi64(a, 32);
    __m256i bhi = _mm256_srli_epi64(b, 32);

    // mul_epu32: 取每 64 位通道的低 32 位做无符号乘，得 64 位积。
    __m256i p_lo = _mm256_mul_epu32(alo, blo);      // 低位积（权重 2^0）
    __m256i p_a_b = _mm256_mul_epu32(alo, bhi);     // 交叉积（权重 2^32）
    __m256i p_b_a = _mm256_mul_epu32(ahi, blo);     // 交叉积（权重 2^32）
    __m256i mid = _mm256_add_epi64(p_a_b, p_b_a);
    __m256i mid_shl = _mm256_slli_epi64(mid, 32);   // 交叉项左移 32 位归位

    return _mm256_add_epi64(p_lo, mid_shl);
}

// 功能: 批量计算 key 的 XXH64（seed=0），供 Bloom filter 构建/探测。
// 原理: 向量化思路是「拆两段」——XXH64 主体（条带循环）分支多、
//   数据依赖强，不适合 SIMD，仍逐 key 标量算到 NoFinalMix；最后三步
//   雪崩混淆（xor-shift/mul 定式）无分支，4 个 key 装进一个 256 位
//   寄存器 4 路并行完成。两段拼合与完整 XXH64_Scalar 逐位一致。
// 参数: keys/key_lens 各 key 指针与长度（字节）；count 个数；
//   hashes 输出数组（容量 >= count）。返回: 无（结果写 hashes）。
// 线程安全: 纯函数，可并发；调用前提是 AVX2Probe 已确认支持。
void BloomHash::HashBatchAVX2(const char* const* keys, const size_t* key_lens,
    size_t count, uint64_t* hashes) noexcept {
    // XXH64 官方算法常量（xxHash 规范定义），非自造魔数，禁止改动。
    constexpr uint64_t PRIME64_2 = 0xC2B2AE3D27D4EB4FULL;
    constexpr uint64_t PRIME64_3 = 0x165667B19E3779F9ULL;

    const __m256i prime2 = _mm256_set1_epi64x(static_cast<long long>(PRIME64_2));
    const __m256i prime3 = _mm256_set1_epi64x(static_cast<long long>(PRIME64_3));

    size_t i = 0;
    // 主循环: 4 个 key 一组向量化收尾；不足 4 个退出走标量尾循环。
    for (; i + 4 <= count; i += 4) {
        uint64_t h[4];   // 4 个 key 的「无收尾混淆」中间哈希
        h[0] = XXH64_Scalar_NoFinalMix(keys[i + 0], key_lens[i + 0]);
        h[1] = XXH64_Scalar_NoFinalMix(keys[i + 1], key_lens[i + 1]);
        h[2] = XXH64_Scalar_NoFinalMix(keys[i + 2], key_lens[i + 2]);
        h[3] = XXH64_Scalar_NoFinalMix(keys[i + 3], key_lens[i + 3]);

        // 雪崩混淆三步（XXH64 avalanche）：h^=h>>33; h*=P2; h^=h>>29;
        // h*=P3; h^=h>>32——4 通道同步执行，移位量 33/29/32 来自算法规范。
        __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(h));
        v = _mm256_xor_si256(v, _mm256_srli_epi64(v, 33));
        v = LSM_MulloEpi64AVX2(v, prime2);
        v = _mm256_xor_si256(v, _mm256_srli_epi64(v, 29));
        v = LSM_MulloEpi64AVX2(v, prime3);
        v = _mm256_xor_si256(v, _mm256_srli_epi64(v, 32));
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(hashes + i), v);
    }

    // 尾循环: 余下 0..3 个 key 走完整标量 XXH64，结果与向量路径一致。
    for (; i < count; ++i) {
        hashes[i] = XXH64_Scalar(keys[i], key_lens[i], 0);
    }
}

} // namespace lsm

#endif // MSVC x64 && !LSM_DISABLE_AVX2_HASH