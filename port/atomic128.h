#pragma once
// ============================================================================
// 文件: port/atomic128.h
// 模块: 平台层（128 位原子 lock-free 特化）
// 职责: 提供 16 字节原子的 lock-free load/store/CAS。x86-64 上 MSVC 用
//   _InterlockedCompareExchange128、GCC/Clang 用 lock cmpxchg16b 内联汇编，
//   配合 SSE 对齐 16 字节读写（仅在 GenuineIntel/AuthenticAMD 且 CPUID 报告 CX16 + AVX 时使用），摆脱
//   std::atomic 对 16 字节结构的 libatomic/内部锁回退。
//
// CPU 兼容性:
//   - cmpxchg16b 需 CPUID ECX[13]（CX16）；Intel SDM 与 AMD APM Vol.2
//     对 AVX CPU 的对齐 16B load/store 给出原子性保证；运行时检测 vendor
//     与 CX16+AVX，一次缓存；未知厂商不假定具备相同保证。
//     不满足完整条件时回退 mutex（不依赖 libatomic）。
//   - ARM64 本轮回退 mutex；LDXP/STXP 或 LSE CASP 特化留待后续。
//   - 非 x86-64 一律回退 mutex。
//
// 内存序说明:
//   - Cas128 使用 lock cmpxchg16b（全屏障），覆盖 acq_rel 语义；
//   - Load128/Store128 用 SSE 对齐读写（x86 TSO 下天然 acquire/release），
//     仅需编译器屏障（memory clobber / _ReadWriteBarrier）。
// ============================================================================
#include <atomic>
#include <cstdint>
#include <mutex>
#if defined(_MSC_VER)
#include <intrin.h>
#include <emmintrin.h>
#endif

namespace lsm {
namespace port {

// 16 字节可原子操作载体（lo/hi 两个 64 位分量）。
struct alignas(16) Uint128 {
    uint64_t lo = 0;
    uint64_t hi = 0;
};

// CPUID CX16 检测（x86-64 cmpxchg16b 支持；Nehalem 2008+）。
// 每进程检测一次（静态局部缓存），后续调用零开销。
inline bool HasCx16() noexcept {
    static const bool has = []() noexcept {
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
        int regs[4] = { 0 };
        __cpuidex(regs, 1, 0);
        return (regs[2] & (1 << 13)) != 0;   // ECX[13] = CX16
#elif defined(__GNUC__) && (defined(__x86_64__) || defined(__i386__))
        uint32_t ecx = 0;
        __asm__ __volatile__("cpuid" : "=c"(ecx) : "a"(1) : "ebx", "edx");
        return (ecx & (1u << 13)) != 0;
#else
        return false;
#endif
    }();
    return has;
}

// Intel SDM and AMD APM both guarantee aligned 16-byte load/store atomicity
// when AVX is enumerated. Restrict the fast path to those documented vendors;
// unknown x86 vendors use the mutex fallback even if they expose AVX+CX16.
inline bool SupportsKnownVendorAvxAtomic128LoadStore(
    uint32_t vendor_ebx, uint32_t vendor_edx, uint32_t vendor_ecx,
    uint32_t feature_ecx) noexcept {
    constexpr uint32_t kGenuineIntelEbx = 0x756e6547u; // "Genu"
    constexpr uint32_t kGenuineIntelEdx = 0x49656e69u; // "ineI"
    constexpr uint32_t kGenuineIntelEcx = 0x6c65746eu; // "ntel"
    constexpr uint32_t kAuthenticAmdEbx = 0x68747541u; // "Auth"
    constexpr uint32_t kAuthenticAmdEdx = 0x69746e65u; // "enti"
    constexpr uint32_t kAuthenticAmdEcx = 0x444d4163u; // "cAMD"
    constexpr uint32_t kCx16 = 1u << 13;
    constexpr uint32_t kAvx = 1u << 28;
    const bool genuine_intel = vendor_ebx == kGenuineIntelEbx &&
        vendor_edx == kGenuineIntelEdx && vendor_ecx == kGenuineIntelEcx;
    const bool authentic_amd = vendor_ebx == kAuthenticAmdEbx &&
        vendor_edx == kAuthenticAmdEdx && vendor_ecx == kAuthenticAmdEcx;
    return (genuine_intel || authentic_amd) &&
        (feature_ecx & (kCx16 | kAvx)) == (kCx16 | kAvx);
}

// The fast path is x86-64 Intel/AMD only; unknown vendors, 32-bit and non-x86
// targets always use the mutex-backed implementation.
inline bool HasAtomic128LoadStore() noexcept {
#if defined(_M_X64) || defined(__x86_64__)
    static const bool has = []() noexcept {
        uint32_t vendor_ebx = 0, vendor_ecx = 0, vendor_edx = 0;
        uint32_t feature_ecx = 0;
#if defined(_MSC_VER)
        int regs[4] = { 0 };
        __cpuidex(regs, 0, 0);
        vendor_ebx = static_cast<uint32_t>(regs[1]);
        vendor_edx = static_cast<uint32_t>(regs[3]);
        vendor_ecx = static_cast<uint32_t>(regs[2]);
        __cpuidex(regs, 1, 0);
        feature_ecx = static_cast<uint32_t>(regs[2]);
#elif defined(__GNUC__) || defined(__clang__)
        uint32_t eax = 0;
        __asm__ __volatile__("cpuid"
            : "+a"(eax), "=b"(vendor_ebx), "=c"(vendor_ecx), "=d"(vendor_edx));
        uint32_t leaf1_eax = 1, leaf1_ebx = 0, leaf1_edx = 0;
        __asm__ __volatile__("cpuid"
            : "+a"(leaf1_eax), "=b"(leaf1_ebx),
              "=c"(feature_ecx), "=d"(leaf1_edx));
        (void)leaf1_ebx;
        (void)leaf1_edx;
#else
        return false;
#endif
        return SupportsKnownVendorAvxAtomic128LoadStore(
            vendor_ebx, vendor_edx, vendor_ecx, feature_ecx);
    }();
    return has;
#else
    return false;
#endif
}

// 自旋让出（CAS 循环失败退避用）：x86 pause，其余空操作。
inline void SpinRelax() noexcept {
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
    _mm_pause();
#elif defined(__GNUC__) && (defined(__x86_64__) || defined(__i386__))
    __asm__ __volatile__("pause");
#else
    // 无 pause 的平台：编译器屏障即可。
#endif
}

// lock-free 128 位 CAS：*expected 更新为旧值（失败时）；成功返回 true。
// 不支持特化的平台/CPU：调用方应改用 std::atomic<Uint128>（内部锁）。
inline bool Cas128(Uint128* p, Uint128* expected, const Uint128& desired) noexcept {
#if defined(_MSC_VER) && defined(_M_X64)
    if (!HasCx16()) return false;   // 调用方回退 std::atomic
    return _InterlockedCompareExchange128(
        reinterpret_cast<volatile __int64*>(p),
        static_cast<__int64>(desired.hi), static_cast<__int64>(desired.lo),
        reinterpret_cast<__int64*>(expected)) == 1;
#elif defined(__GNUC__) && defined(__x86_64__)
    if (!HasCx16()) return false;   // 调用方回退 std::atomic
    unsigned long long edx = expected->hi;
    unsigned long long eax = expected->lo;
    unsigned char ok = 0;
    __asm__ __volatile__(
        "lock cmpxchg16b %[mem]\n\t"
        "sete %[ok]"
        : [ok] "=q"(ok), "+d"(edx), "+a"(eax), [mem] "+m"(*p)
        : "b"(static_cast<unsigned long long>(desired.lo)),
          "c"(static_cast<unsigned long long>(desired.hi))
        : "cc", "memory");
    expected->lo = eax;
    expected->hi = edx;
    return ok != 0;
#else
    return false;   // 非 x86-64：调用方回退 std::atomic
#endif
}

// lock-free 128 位 load（16 字节对齐 SSE 读；x86 TSO 下天然 acquire）。
// Load/store compiler barriers complement the x86 hardware ordering.
inline Uint128 Load128(const Uint128* p) noexcept {
#if defined(_MSC_VER) && defined(_M_X64)
    Uint128 r;
    _mm_store_si128(reinterpret_cast<__m128i*>(&r),
        _mm_load_si128(reinterpret_cast<const __m128i*>(p)));
    _ReadWriteBarrier();
    return r;
#elif defined(__GNUC__) && defined(__x86_64__)
    Uint128 r;
    __asm__ __volatile__("movdqa %[m], %[d]" : [d] "=x"(r) : [m] "m"(*p) : "memory");
    return r;
#else
    return Uint128{};   // 非 x86-64：Load128 不启用（Atomic128 走 slow_ 回退）
#endif
}

// lock-free 128 位 store（16 字节对齐 SSE 写；x86 TSO 下天然 release）。
inline void Store128(Uint128* p, const Uint128& v) noexcept {
#if defined(_MSC_VER) && defined(_M_X64)
    _ReadWriteBarrier();
    _mm_store_si128(reinterpret_cast<__m128i*>(p),
        _mm_load_si128(reinterpret_cast<const __m128i*>(&v)));
#elif defined(__GNUC__) && defined(__x86_64__)
    __asm__ __volatile__("movdqa %[s], %[m]" : [m] "=m"(*p) : [s] "x"(v) : "memory");
#else
    (void)p; (void)v;   // 非 x86-64：Store128 不启用（Atomic128 走 slow_ 回退）
#endif
}

// 128 位原子的统一封装：特化可用（Intel/AMD x86-64 + CX16 + AVX）走 lock-free 路径，
// 否则回退 mutex + 普通 16 字节读写（不依赖 std::atomic<16B>/libatomic）。
// 与 std::atomic 兼容的常用接口。
class Atomic128 {
public:
    explicit Atomic128(Uint128 v = Uint128{}) noexcept : v_(v) {
        // ThreadSanitizer cannot observe the acquire/release semantics inside
        // the hand-written cmpxchg16b/SSE assembly above. Use the existing
        // mutex-backed implementation in sanitizer builds so TSan sees the
        // synchronization edges and can still check the queue's node lifetime
        // and next-pointer protocol. Optimized non-sanitized builds keep the
        // lock-free 128-bit fast path.
#if defined(__SANITIZE_THREAD__)
        use_fast_ = false;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
        use_fast_ = false;
#else
        use_fast_ = HasAtomic128LoadStore();
#endif
#else
        use_fast_ = HasAtomic128LoadStore();
#endif
    }

    Uint128 Load(std::memory_order) const noexcept {
        if (use_fast_) return Load128(&v_);
        std::lock_guard<std::mutex> lk(mu_);
        return v_;
    }

    void Store(const Uint128& v, std::memory_order) noexcept {
        if (use_fast_) { Store128(&v_, v); return; }
        std::lock_guard<std::mutex> lk(mu_);
        v_ = v;
    }

    // CAS 循环体：期望/新值，成功返回 true，失败 *expected 更新为旧值。
    bool CompareExchangeWeak(Uint128& expected, const Uint128& desired,
        std::memory_order) noexcept {
        if (use_fast_) return Cas128(&v_, &expected, desired);
        std::lock_guard<std::mutex> lk(mu_);
        if (v_.lo == expected.lo && v_.hi == expected.hi) {
            v_ = desired;
            return true;
        }
        expected = v_;
        return false;
    }

private:
    alignas(16) Uint128 v_;
    bool use_fast_;
    mutable std::mutex mu_;   // 回退路径的互斥保护（老 CPU / 非 x86-64）
};

} // namespace port
} // namespace lsm
