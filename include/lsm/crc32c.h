// ============================================================================
// 文件: include/lsm/crc32c.h
// 模块: 校验和（CRC32C / Castagnoli）
// 职责: 为 WAL 记录与 SST block trailer 提供 CRC32C 校验，检测磁盘/传输位翻转。
//
// 设计要点:
//   - 双后端：软件逐字节查表（256 项，多项式 0x82F63B78 的反射形式）
//     vs SSE4.2 硬件 crc32 指令（x86-64 每次消化 8 字节）。
//   - 运行时 CPUID 分派：首次调用探测 CPU 能力并缓存函数指针，之后每次
//     计算仅一次 acquire load + 间接调用；老 CPU 自动回退软件路径。
//   - 主库不加全局 -march//arch；GCC/Clang 用函数级 target("sse4.2")，
//     MSVC 用独立编译单元 src/crc32c_hw_sse42.cpp 局部开 SSE4.2。
//   - LSM_CRC_BACKEND=software/hardware 环境变量或 Configure() 可强制指定，
//     供 A/B 基准与回归对照。
// 性能相关: 硬件路径比查表快数倍，flush/compaction/读块校验都走此热点；
//   分派结果缓存后开销近乎为零。
// 注意事项: CRC32C 是磁盘格式的一部分（多项式/初值/终值异或不可改动，
//   有逐字节回归守护）；Configure 仅应在启动/测试单线程阶段调用。
// ============================================================================
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>

// 目标架构检测：x86-64 可用 64 位 crc32 指令（每次 8 字节），
// 32 位 x86 只能用 32/8 位变体；其他架构一律软件查表。
#if defined(__x86_64__) || defined(_M_X64)
    #define LSM_CRC_X86_64 1
#else
    #define LSM_CRC_X86_64 0
#endif

#if defined(__i386__) || defined(_M_IX86)
    #define LSM_CRC_X86_32 1
#else
    #define LSM_CRC_X86_32 0
#endif

// 阶段 7.1：MSVC 同样启用硬件 CRC32C。GCC/Clang 用函数级 target 属性，
// MSVC 用独立编译单元 src/crc32c_hw_sse42.cpp（CMake 仅对该单元开 SSE4.2），
// 两侧都保留运行时分派，无 SSE4.2 的 CPU 自动降级软件路径。
#if (LSM_CRC_X86_64 || LSM_CRC_X86_32) && \
    !defined(LSM_DISABLE_HW_CRC) && \
    (defined(__GNUC__) || defined(__clang__) || defined(_MSC_VER))
    #define LSM_CRC_HAS_SSE42_CODE 1
    #if defined(_MSC_VER)
        #include <intrin.h>
    #else
        #include <cpuid.h>
        #include <nmmintrin.h>
    #endif
#else
    #define LSM_CRC_HAS_SSE42_CODE 0
#endif

namespace lsm {

// CRC32C 计算器（全静态）：对外 Compute/Extend，内部按 CPU 能力分派后端。
class CRC32C {
public:
    // 后端选择：kAuto 自动探测（可被环境变量覆盖）；kSoftware/kHardware 强制指定。
    enum class Backend : int {
        kAuto     = 0,
        kSoftware = 1,
        kHardware = 2,
    };

    // 功能: 设定后端偏好并清空分派缓存，下次计算重新解析。
    // 注意: 三个 store 非原子整体，仅应在启动/测试的单线程阶段调用；
    //   强制 kHardware 但 CPU 不支持时仍会安全回退软件路径。
    static void Configure(Backend b) noexcept {
        backend_.store(static_cast<int>(b), std::memory_order_release);
        impl_.store(static_cast<ImplFn>(nullptr), std::memory_order_release);
        resolved_.store(0, std::memory_order_release);
    }

    // 当前配置的后端偏好（非实际生效后端）。
    static Backend CurrentBackend() noexcept {
        return static_cast<Backend>(backend_.load(std::memory_order_acquire));
    }

    // CPU 是否支持 SSE4.2（含 crc32 指令）。magic static 保证探测只执行一次
    // 且线程安全；未编译硬件代码的平台上恒 false。
    static bool HardwareAvailable() noexcept {
#if LSM_CRC_HAS_SSE42_CODE
        static const bool has = HardwareProbe();
        return has;
#else
        return false;
#endif
    }

    // 实际生效后端名（触发一次解析），供日志/基准展示："hardware-sse4.2"/"software"。
    static std::string EffectiveBackendName() {
        Resolve();
        int r = resolved_.load(std::memory_order_acquire);
        return r == 2 ? "hardware-sse4.2" : "software";
    }

    // 功能: 计算 data[0..n) 的 CRC32C（初值 0）。
    // 线程安全: 可并发；首次调用内部完成一次性分派。
    static uint32_t Compute(const char* data, size_t n) noexcept {
        return Extend(0, data, n);
    }

    // 功能: 在已有校验值 init_crc 基础上续算 n 字节（分段/流式校验）。
    // 原理: 热路径仅一次 acquire load 取缓存函数指针 + 间接调用；
    //   未解析时走 SlowResolve（CPUID/环境变量，仅首次）。
    // 参数: init_crc 前段 CRC；data/n 待校验字节。返回: 累计 CRC32C。
    // 线程安全: 可并发。
    static uint32_t Extend(uint32_t init_crc, const char* data, size_t n) noexcept {
        ImplFn fn = Resolve();
        return fn(init_crc, data, n);
    }

private:
    // 后端实现函数签名：(init_crc, data, n) -> crc。
    using ImplFn = uint32_t(*)(uint32_t, const char*, size_t);

    // 分派快路径：acquire load 缓存的实现指针；非空即用（与 SlowResolve
    // 的 release store 配对，保证看到的函数指针已完成初始化）。
    static ImplFn Resolve() noexcept {
        ImplFn f = impl_.load(std::memory_order_acquire);
        if (f) return f;
        return SlowResolve();
    }

    // 首次/Configure 后的慢路径解析：读偏好与环境变量、探测 CPU、缓存结果。
    static ImplFn SlowResolve() noexcept;

    // 软件后端：256 项查表逐字节计算（定义见下）。
    static uint32_t ComputeSoftware(uint32_t init, const char* data, size_t n) noexcept;

#if LSM_CRC_HAS_SSE42_CODE
    // CPU 能力检测与硬件实现：GCC/Clang 在本头文件内（target 属性），
    // MSVC 在独立编译单元 src/crc32c_hw_sse42.cpp。
    static bool HardwareProbe() noexcept;
    static uint32_t ComputeHardware(uint32_t init, const char* data, size_t n) noexcept;
#endif

    // 以下均为进程级全局分派状态；release 写 / acquire 读。
    static inline std::atomic<int>    backend_{static_cast<int>(Backend::kAuto)};  // 后端偏好（Backend 枚举值）
    static inline std::atomic<ImplFn> impl_{static_cast<ImplFn>(nullptr)};         // 已解析实现指针；null=未解析
    static inline std::atomic<int>    resolved_{0};                                // 生效后端：0=未解析 1=软件 2=硬件
};

// 功能: 软件 CRC32C——256 项查表，每字节一次查表 + 异或 + 移位。
// 原理: 表项 t[i] = 字节 i 经 8 轮反射多项式除法的余数，把逐位运算
//   摊成逐字节查表；magic static 保证表只构建一次且线程安全。
// 注意: 多项式与初/终值异或是磁盘格式契约（WAL/SST 校验），禁止改动。
// 线程安全: 纯函数，可并发。
inline uint32_t CRC32C::ComputeSoftware(uint32_t init, const char* data, size_t n) noexcept {
    static const uint32_t* table = [] {
        static uint32_t t[256];
        // CRC32C（Castagnoli）多项式 0x1EDC6F41 的位反射形式。
        constexpr uint32_t poly = 0x82F63B78u;
        // 建表循环：对每个字节值模拟 8 步移位/异或除法。
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k)
                c = (c & 1) ? (poly ^ (c >> 1)) : (c >> 1);
            t[i] = c;
        }
        return t;
    }();

    // 标准 CRC 流程：初值取反 → 逐字节查表 → 结果取反。
    uint32_t crc = init ^ 0xFFFFFFFFu;
    for (size_t i = 0; i < n; ++i)
        crc = table[(crc ^ static_cast<uint8_t>(data[i])) & 0xFF] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFu;
}

#if LSM_CRC_HAS_SSE42_CODE && !defined(_MSC_VER)
// 功能: CPUID 探测 SSE4.2（含 crc32 指令）。
// 原理: CPUID leaf 1 的 ECX bit 20 即 SSE4.2 特性位；运行时判定，
//   与编译期是否生成指令解耦——这是老 CPU 安全回退的依据。
inline bool CRC32C::HardwareProbe() noexcept {
    unsigned a, b, c, d;
    if (!__get_cpuid(1, &a, &b, &c, &d)) return false;
    return (c & (1u << 20)) != 0;
}

// 功能: 硬件 CRC32C——SSE4.2 crc32 指令直接按机器字消化数据。
// 原理: x86-64 主循环每次 8 字节（_mm_crc32_u64），余量按 4 字节、
//   1 字节收尾；单指令完成查表法 8 轮的工作，比软件快数倍。
//   memcpy 装载避免未对齐/严格别名 UB，编译器会优化成裸 load。
// 注意: target("sse4.2") 仅本函数局部开指令集，主库不加全局开关；
//   调用前提是 HardwareProbe 已确认支持。结果与软件路径逐位一致。
// 线程安全: 纯函数，可并发。
__attribute__((target("sse4.2")))
inline uint32_t CRC32C::ComputeHardware(uint32_t init, const char* data, size_t n) noexcept {
    uint32_t crc = init ^ 0xFFFFFFFFu;

#if LSM_CRC_X86_64
    // 主循环：8 字节一步，直到不足 8 字节。
    while (n >= 8) {
        uint64_t v;
        std::memcpy(&v, data, 8);
        crc = static_cast<uint32_t>(_mm_crc32_u64(crc, v));
        data += 8;
        n -= 8;
    }
#endif

    // 余量：先 4 字节（若有）。
    if (n >= 4) {
        uint32_t v;
        std::memcpy(&v, data, 4);
        crc = _mm_crc32_u32(crc, v);
        data += 4;
        n -= 4;
    }

    // 最后 0..3 字节逐个消化。
    while (n > 0) {
        crc = _mm_crc32_u8(crc, static_cast<uint8_t>(*data));
        ++data;
        --n;
    }

    return crc ^ 0xFFFFFFFFu;
}
#endif

// 功能: 首次（或 Configure 重置后）解析实际后端并缓存函数指针。
// 流程: 双检缓存 → 读偏好 → kAuto 时读 LSM_CRC_BACKEND 环境变量覆盖 →
//   允许硬件且 CPU 支持则选硬件，否则软件 → release 发布结果。
// 注意: 多线程同时进入会重复探测，但结果幂等（同一函数指针），无正确性问题；
//   强制 hardware 而 CPU 不支持时静默回退软件，保证可移植。
// 线程安全: 可并发（幂等 + acquire/release 发布）。
inline CRC32C::ImplFn CRC32C::SlowResolve() noexcept {
    // 双检：可能已被其他线程解析完成。
    ImplFn already = impl_.load(std::memory_order_acquire);
    if (already) return already;

    Backend b = CurrentBackend();

    // 分支：仅 kAuto 尊重环境变量（显式 Configure 优先级更高），
    // 供基准测试强制对照软件/硬件路径。
    if (b == Backend::kAuto) {
        if (const char* env = std::getenv("LSM_CRC_BACKEND")) {
            if (std::strcmp(env, "software") == 0)      b = Backend::kSoftware;
            else if (std::strcmp(env, "hardware") == 0) b = Backend::kHardware;
        }
    }

    ImplFn f = nullptr;
    int resolved = 1;

    // 分支：偏好允许硬件且编译进了硬件代码且 CPU 实测支持，才选硬件。
    if (b == Backend::kHardware || b == Backend::kAuto) {
#if LSM_CRC_HAS_SSE42_CODE
        if (HardwareAvailable()) {
            f = &ComputeHardware;
            resolved = 2;
        }
#endif
    }

    // 兜底：软件路径在任何平台都可用。
    if (!f) {
        f = &ComputeSoftware;
        resolved = 1;
    }

    // release 发布：与 Resolve 的 acquire load 配对，读者见到指针即见完整初始化。
    impl_.store(f, std::memory_order_release);
    resolved_.store(resolved, std::memory_order_release);
    return f;
}

} // namespace lsm
