// ============================================================================
// 文件: include/lsm/hash_avx2.h
// 模块: Bloom filter 键哈希（XXH64）
// 职责: 为 Bloom filter 构建/探测提供批量 64 位键哈希（XXH64 算法）。
//
// 设计要点:
//   - 双后端：标量 XXH64 vs AVX2 4 路并行"收尾混淆"（final mix）加速。
//     主体累积仍逐 key 标量（NoFinalMix 变体），4 个 key 的收尾三步
//     移位/异或/乘法打包进 256 位向量一次完成。
//   - AVX2 无原生 64×64 乘法（vpmullq 属 AVX512），用 32×32 无符号乘法
//     组合模拟低 64 位结果（LSM_MulloEpi64AVX2），与标量逐位一致。
//   - 运行时 CPUID 分派 + 函数指针缓存；LSM_HASH_BACKEND=software/avx2
//     环境变量或 Configure() 强制指定，供 A/B 对照。
//   - 主库不加全局 -march//arch；GCC/Clang 函数级 target("avx2")，
//     MSVC 独立编译单元 src/hash_avx2_msvc.cpp 局部开 /arch:AVX2。
// 性能相关: Bloom 是读放大控制核心，每次 SST 构建/点查都要哈希大量 key；
//   AVX2 收尾并行降低哈希 CPU 占比，老 CPU 自动回退标量保证可移植。
// 注意事项: 哈希结果决定 Bloom 位分布，算法常量（XXH64 素数）与流程
//   不可改动，否则新旧 filter 不兼容；lsm_hash_test 守护标量/AVX2 一致性。
// ============================================================================
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>

// ============================================================================
// 平台与编译器检测
// ============================================================================
#if defined(__x86_64__) || defined(_M_X64)
#define LSM_HASH_X86_64 1
#else
#define LSM_HASH_X86_64 0
#endif

// 阶段 7.2：MSVC 同样启用 AVX2 路径。GCC/Clang 用函数级 target 属性，
// MSVC 用独立编译单元 src/hash_avx2_msvc.cpp（CMake 仅对该单元开 /arch:AVX2），
// 两侧都保留运行时分派，无 AVX2 的 CPU 自动降级标量路径。
#if LSM_HASH_X86_64 && !defined(LSM_DISABLE_AVX2_HASH) && \
    (defined(__GNUC__) || defined(__clang__) || defined(_MSC_VER))
#define LSM_HASH_HAS_AVX2_CODE 1
#if !defined(_MSC_VER)
#include <immintrin.h>
#endif
#else
#define LSM_HASH_HAS_AVX2_CODE 0
#endif

namespace lsm {

    // Bloom 键哈希计算器（全静态）：批量接口 HashBatch，内部按 CPU 能力分派。
    class BloomHash {
    public:
        // 后端选择：kAuto 自动探测（可被环境变量覆盖）；其余强制指定。
        enum class Backend : int { kAuto = 0, kSoftware = 1, kAVX2 = 2 };

        // 功能: 设定后端偏好并清空分派缓存，下次计算重新解析。
        // 注意: 三个 store 非原子整体，仅应在启动/测试单线程阶段调用。
        static void Configure(Backend b) noexcept {
            backend_.store(static_cast<int>(b), std::memory_order_release);
            impl_.store(static_cast<BatchFn>(nullptr), std::memory_order_release);
            resolved_.store(0, std::memory_order_release);
        }

        // 当前配置的后端偏好（非实际生效后端）。
        static Backend CurrentBackend() noexcept {
            return static_cast<Backend>(backend_.load(std::memory_order_acquire));
        }

        // CPU 是否支持 AVX2。magic static 保证探测只执行一次且线程安全；
        // 未编译 AVX2 代码的平台上恒 false。
        static bool AVX2Available() noexcept {
#if LSM_HASH_HAS_AVX2_CODE
            static const bool has = AVX2Probe();
            return has;
#else
            return false;
#endif
        }

        // 实际生效后端名（触发一次解析）："avx2-4way"/"software-scalar"。
        static std::string EffectiveBackendName() {
            Resolve();
            return resolved_.load(std::memory_order_acquire) == 2
                ? "avx2-4way" : "software-scalar";
        }

        // 功能: 批量计算 count 个 key 的 XXH64（seed=0），写入 hashes[0..count)。
        // 原理: 热路径一次 acquire load 取缓存函数指针 + 间接调用；
        //   批量接口让 AVX2 后端能按 4 个一组做向量化收尾。
        // 参数: keys 指针数组；key_lens 各 key 字节数；count 条数；hashes 输出。
        // 线程安全: 可并发（首次调用内部完成一次性分派）。
        static void HashBatch(const char* const* keys, const size_t* key_lens,
            size_t count, uint64_t* hashes) noexcept {
            BatchFn fn = Resolve();
            fn(keys, key_lens, count, hashes);
        }

        // 单 key 便捷封装：包装成 1 元批走同一分派路径，保证结果一致。
        static uint64_t HashOne(const char* data, size_t n) noexcept {
            const char* k[1] = { data };
            size_t l[1] = { n };
            uint64_t h[1];
            HashBatch(k, l, 1, h);
            return h[0];
        }

    private:
        // 批量哈希实现函数签名：(keys, key_lens, count, hashes)。
        using BatchFn = void(*)(const char* const*, const size_t*, size_t, uint64_t*);

        // 分派快路径：acquire load 缓存实现指针（与 SlowResolve 的 release
        // store 配对）；未解析走慢路径。
        static BatchFn Resolve() noexcept {
            BatchFn f = impl_.load(std::memory_order_acquire);
            if (f) return f;
            return SlowResolve();
        }

        // 首次/Configure 后的慢路径解析：偏好 + 环境变量 + CPUID，缓存结果。
        static BatchFn SlowResolve() noexcept;

        // 标量后端：逐 key 调用 XXH64_Scalar。
        static void HashBatchSoftware(const char* const* keys, const size_t* key_lens,
            size_t count, uint64_t* hashes) noexcept;

#if LSM_HASH_HAS_AVX2_CODE
        // CPU 能力检测与 AVX2 实现：GCC/Clang 在本头文件内（target 属性），
        // MSVC 在独立编译单元 src/hash_avx2_msvc.cpp。
        static bool AVX2Probe() noexcept;
        static void HashBatchAVX2(const char* const* keys, const size_t* key_lens,
            size_t count, uint64_t* hashes) noexcept;
#endif

        // 进程级全局分派状态；release 写 / acquire 读。
        static inline std::atomic<int>     backend_{ static_cast<int>(Backend::kAuto) };  // 后端偏好（Backend 枚举值）
        static inline std::atomic<BatchFn> impl_{ static_cast<BatchFn>(nullptr) };        // 已解析实现指针；null=未解析
        static inline std::atomic<int>     resolved_{ 0 };                                // 生效后端：0=未解析 1=标量 2=AVX2
    };

    // ============================================================================
    // XXH64 标量实现
    //
    // 功能: 标准 XXH64 哈希（与 xxHash 参考实现逐位一致）。
    // 原理: >=32B 输入用 4 个独立累加器并行吃 32B 条带（乱序 CPU 可流水），
    //   合并后依序消化 8/4/1 字节余量，最后三步移位/异或/乘法"雪崩混淆"
    //   保证低位也充分混合——Bloom 双哈希探测依赖各位均匀。
    // 参数: input/len 输入字节；seed 种子（Bloom 固定用 0）。返回: 64 位哈希。
    // 线程安全: 纯函数，可并发。
    // 注意: 五个素数是 XXH64 算法常量，改动即改变哈希结果，禁止修改。
    // ============================================================================
    inline uint64_t XXH64_Scalar(const void* input, size_t len, uint64_t seed = 0) {
        constexpr uint64_t PRIME64_1 = 0x9E3779B185EBCA87ULL;
        constexpr uint64_t PRIME64_2 = 0xC2B2AE3D27D4EB4FULL;
        constexpr uint64_t PRIME64_3 = 0x165667B19E3779F9ULL;
        constexpr uint64_t PRIME64_4 = 0x85EBCA77C2B2AE63ULL;
        constexpr uint64_t PRIME64_5 = 0x27D4EB2F165667C5ULL;

        const uint8_t* p = static_cast<const uint8_t*>(input);
        const uint8_t* const end = p + len;
        uint64_t h64;

        // memcpy 装载：避免未对齐/严格别名 UB，编译器优化为裸 load。
        auto read32 = [](const uint8_t* ptr) -> uint32_t {
            uint32_t v; std::memcpy(&v, ptr, 4); return v;
            };
        auto read64 = [](const uint8_t* ptr) -> uint64_t {
            uint64_t v; std::memcpy(&v, ptr, 8); return v;
            };
        // 64 位循环左移。
        auto rotl = [](uint64_t x, int r) -> uint64_t {
            return (x << r) | (x >> (64 - r));
            };
        // XXH64 单轮混合：乘-加-旋转-乘。
        auto round = [&](uint64_t acc, uint64_t input) -> uint64_t {
            acc += input * PRIME64_2;
            acc = rotl(acc, 31);
            acc *= PRIME64_1;
            return acc;
            };
        // 累加器合并轮：把一条 32B 通道的状态混入总哈希。
        auto mergeRound = [&](uint64_t acc, uint64_t val) -> uint64_t {
            val = round(0, val);
            acc ^= val;
            acc = acc * PRIME64_1 + PRIME64_4;
            return acc;
            };

        // 分支：长输入走 4 累加器条带路径；短输入直接进余量消化。
        if (len >= 32) {
            uint64_t v1 = seed + PRIME64_1 + PRIME64_2;
            uint64_t v2 = seed + PRIME64_2;
            uint64_t v3 = seed + 0;
            uint64_t v4 = seed - PRIME64_1;

            const uint8_t* const limit = end - 32;
            // 条带循环：每轮 4 通道各吃 8 字节（共 32B），通道间无数据依赖。
            do {
                v1 = round(v1, read64(p)); p += 8;
                v2 = round(v2, read64(p)); p += 8;
                v3 = round(v3, read64(p)); p += 8;
                v4 = round(v4, read64(p)); p += 8;
            } while (p <= limit);

            // 合并 4 通道：旋转错位相加后逐通道 mergeRound。
            h64 = rotl(v1, 1) + rotl(v2, 7) + rotl(v3, 12) + rotl(v4, 18);
            h64 = mergeRound(h64, v1);
            h64 = mergeRound(h64, v2);
            h64 = mergeRound(h64, v3);
            h64 = mergeRound(h64, v4);
        }
        else {
            h64 = seed + PRIME64_5;
        }

        h64 += static_cast<uint64_t>(len);

        // 余量消化：按 8 → 4 → 1 字节粒度依序混入。
        while (p + 8 <= end) {
            uint64_t k1 = round(0, read64(p));
            h64 ^= k1;
            h64 = rotl(h64, 27) * PRIME64_1 + PRIME64_4;
            p += 8;
        }
        if (p + 4 <= end) {
            h64 ^= static_cast<uint64_t>(read32(p)) * PRIME64_1;
            h64 = rotl(h64, 23) * PRIME64_2 + PRIME64_3;
            p += 4;
        }
        while (p < end) {
            h64 ^= static_cast<uint64_t>(*p) * PRIME64_5;
            h64 = rotl(h64, 11) * PRIME64_1;
            ++p;
        }

        // 收尾雪崩混淆（avalanche）：三步移位/异或/乘法，让高位变化波及低位。
        h64 ^= h64 >> 33;
        h64 *= PRIME64_2;
        h64 ^= h64 >> 29;
        h64 *= PRIME64_3;
        h64 ^= h64 >> 32;
        return h64;
    }

    // 功能: XXH64 前半段（seed 固定 0），省略最后三步雪崩混淆。
    // 用途: 专供 AVX2 批量路径——4 个 key 各自算到这里，收尾混淆由
    //   HashBatchAVX2 用向量指令 4 路并行完成，两段拼合 == XXH64_Scalar。
    // 注意: 单独使用其结果不是完整 XXH64，勿直接当哈希用。纯函数，可并发。
    inline uint64_t XXH64_Scalar_NoFinalMix(const void* input, size_t len) {
        constexpr uint64_t PRIME64_1 = 0x9E3779B185EBCA87ULL;
        constexpr uint64_t PRIME64_2 = 0xC2B2AE3D27D4EB4FULL;
        constexpr uint64_t PRIME64_3 = 0x165667B19E3779F9ULL;
        constexpr uint64_t PRIME64_4 = 0x85EBCA77C2B2AE63ULL;
        constexpr uint64_t PRIME64_5 = 0x27D4EB2F165667C5ULL;

        const uint8_t* p = static_cast<const uint8_t*>(input);
        const uint8_t* const end = p + len;
        uint64_t h64;

        auto read32 = [](const uint8_t* ptr) -> uint32_t {
            uint32_t v; std::memcpy(&v, ptr, 4); return v;
            };
        auto read64 = [](const uint8_t* ptr) -> uint64_t {
            uint64_t v; std::memcpy(&v, ptr, 8); return v;
            };
        auto rotl = [](uint64_t x, int r) -> uint64_t {
            return (x << r) | (x >> (64 - r));
            };
        auto round = [&](uint64_t acc, uint64_t input) -> uint64_t {
            acc += input * PRIME64_2;
            acc = rotl(acc, 31);
            acc *= PRIME64_1;
            return acc;
            };
        auto mergeRound = [&](uint64_t acc, uint64_t val) -> uint64_t {
            val = round(0, val);
            acc ^= val;
            acc = acc * PRIME64_1 + PRIME64_4;
            return acc;
            };

        // 与 XXH64_Scalar 相同的条带/合并流程，seed 固定 0。
        if (len >= 32) {
            uint64_t v1 = PRIME64_1 + PRIME64_2;
            uint64_t v2 = PRIME64_2;
            uint64_t v3 = 0;
            uint64_t v4 = 0 - PRIME64_1;

            const uint8_t* const limit = end - 32;
            // 条带循环：4 通道各吃 8 字节，直到不足 32B。
            do {
                v1 = round(v1, read64(p)); p += 8;
                v2 = round(v2, read64(p)); p += 8;
                v3 = round(v3, read64(p)); p += 8;
                v4 = round(v4, read64(p)); p += 8;
            } while (p <= limit);

            h64 = rotl(v1, 1) + rotl(v2, 7) + rotl(v3, 12) + rotl(v4, 18);
            h64 = mergeRound(h64, v1);
            h64 = mergeRound(h64, v2);
            h64 = mergeRound(h64, v3);
            h64 = mergeRound(h64, v4);
        }
        else {
            h64 = PRIME64_5;
        }

        h64 += static_cast<uint64_t>(len);

        // 余量消化：8 → 4 → 1 字节。到此为止，不做收尾混淆。
        while (p + 8 <= end) {
            uint64_t k1 = round(0, read64(p));
            h64 ^= k1;
            h64 = rotl(h64, 27) * PRIME64_1 + PRIME64_4;
            p += 8;
        }
        if (p + 4 <= end) {
            h64 ^= static_cast<uint64_t>(read32(p)) * PRIME64_1;
            h64 = rotl(h64, 23) * PRIME64_2 + PRIME64_3;
            p += 4;
        }
        while (p < end) {
            h64 ^= static_cast<uint64_t>(*p) * PRIME64_5;
            h64 = rotl(h64, 11) * PRIME64_1;
            ++p;
        }
        return h64;
    }

    // 标量批量后端：逐 key 完整 XXH64（seed=0）。任何 CPU 可用的兜底路径。
    inline void BloomHash::HashBatchSoftware(const char* const* keys, const size_t* key_lens,
        size_t count, uint64_t* hashes) noexcept {
        for (size_t i = 0; i < count; ++i) {
            hashes[i] = XXH64_Scalar(keys[i], key_lens[i], 0);
        }
    }

#if LSM_HASH_HAS_AVX2_CODE && !defined(_MSC_VER)

    // CPUID 探测 AVX2（GCC/Clang 内建）；运行时分派依据，老 CPU 返回 false。
    inline bool BloomHash::AVX2Probe() noexcept {
        __builtin_cpu_init();
        return __builtin_cpu_supports("avx2");
    }

    // ============================================================================
    // ★ AVX2 64 位乘法模拟
    //
    // _mm256_mullo_epi64（即 vpmullq）是 AVX512VL+AVX512DQ 指令，
    // 在 AVX2-only CPU 上 GCC 11 会报 "target specific option mismatch"。
    //
    // 用 AVX2 原生的 32×32 无符号乘法组合出 64×64 低 64 位结果：
    //   lo64(a*b) = alo*blo + ((alo*bhi + ahi*blo) << 32)
    //   其中 alo = a & 0xFFFFFFFF, ahi = a >> 32
    //
    // 与标量结果完全一致（只取低 64 位），哈希正确性由 lsm_hash_test 验证。
    // ============================================================================
    // 功能: 4 路 64×64 乘法取低 64 位（a、b 各含 4 个 uint64 通道）。
    // 参数/返回: __m256i 向量，逐通道 lo64(a*b)。线程安全: 纯函数。
    __attribute__((target("avx2")))
        static inline __m256i LSM_MulloEpi64AVX2(__m256i a, __m256i b) {
        const __m256i mask = _mm256_set1_epi64x(0xFFFFFFFFLL);
        // 拆半：alo/ahi 为 a 的低/高 32 位，b 同理。
        __m256i alo = _mm256_and_si256(a, mask);
        __m256i blo = _mm256_and_si256(b, mask);
        __m256i ahi = _mm256_srli_epi64(a, 32);
        __m256i bhi = _mm256_srli_epi64(b, 32);

        __m256i p_lo = _mm256_mul_epu32(alo, blo);    // alo * blo
        __m256i p_a_b = _mm256_mul_epu32(alo, bhi);    // alo * bhi
        __m256i p_b_a = _mm256_mul_epu32(ahi, blo);    // ahi * blo
        // 交叉项左移 32 后相加；ahi*bhi 项整体溢出 64 位，取低位时天然丢弃。
        __m256i mid = _mm256_add_epi64(p_a_b, p_b_a);
        __m256i mid_shl = _mm256_slli_epi64(mid, 32);

        return _mm256_add_epi64(p_lo, mid_shl);
    }

    // 功能: AVX2 批量哈希后端——4 个 key 一组并行走 XXH64 收尾混淆。
    // 原理: 各 key 主体（条带累积 + 余量消化）长度不一难以向量化，仍标量
    //   算到 NoFinalMix；收尾三步（>>33 ^、×P2、>>29 ^、×P3、>>32 ^）
    //   对 4 个中间值完全同构，装入一个 __m256i 一次完成，乘法用
    //   LSM_MulloEpi64AVX2 模拟。结果与标量逐位一致（lsm_hash_test 守护）。
    // 注意: target("avx2") 局部开指令集；调用前提 AVX2Probe 已确认支持。
    // 线程安全: 纯函数，可并发。
    __attribute__((target("avx2")))
        inline void BloomHash::HashBatchAVX2(const char* const* keys, const size_t* key_lens,
            size_t count, uint64_t* hashes) noexcept {
        constexpr uint64_t PRIME64_2 = 0xC2B2AE3D27D4EB4FULL;
        constexpr uint64_t PRIME64_3 = 0x165667B19E3779F9ULL;

        const __m256i prime2 = _mm256_set1_epi64x(static_cast<long long>(PRIME64_2));
        const __m256i prime3 = _mm256_set1_epi64x(static_cast<long long>(PRIME64_3));

        size_t i = 0;
        // 主循环：每轮处理 4 个 key——标量前半段 + 向量收尾混淆。
        for (; i + 4 <= count; i += 4) {
            uint64_t h[4];
            h[0] = XXH64_Scalar_NoFinalMix(keys[i + 0], key_lens[i + 0]);
            h[1] = XXH64_Scalar_NoFinalMix(keys[i + 1], key_lens[i + 1]);
            h[2] = XXH64_Scalar_NoFinalMix(keys[i + 2], key_lens[i + 2]);
            h[3] = XXH64_Scalar_NoFinalMix(keys[i + 3], key_lens[i + 3]);

            // 收尾混淆的向量化：与 XXH64_Scalar 末尾五行一一对应。
            __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(h));
            v = _mm256_xor_si256(v, _mm256_srli_epi64(v, 33));
            v = LSM_MulloEpi64AVX2(v, prime2);            // ★ 用模拟函数
            v = _mm256_xor_si256(v, _mm256_srli_epi64(v, 29));
            v = LSM_MulloEpi64AVX2(v, prime3);            // ★ 用模拟函数
            v = _mm256_xor_si256(v, _mm256_srli_epi64(v, 32));
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(hashes + i), v);
        }

        // 尾部不足 4 个的 key 走完整标量路径。
        for (; i < count; ++i) {
            hashes[i] = XXH64_Scalar(keys[i], key_lens[i], 0);
        }
    }

#endif // LSM_HASH_HAS_AVX2_CODE

    // 功能: 首次（或 Configure 重置后）解析实际后端并缓存函数指针。
    // 流程: 双检缓存 → 读偏好 → kAuto 时读 LSM_HASH_BACKEND 环境变量覆盖 →
    //   允许 AVX2 且 CPU 支持则选 AVX2，否则标量 → release 发布结果。
    // 注意: 多线程同时进入会重复探测但结果幂等，无正确性问题；
    //   强制 avx2 而 CPU 不支持时静默回退标量，保证可移植。
    // 线程安全: 可并发（幂等 + acquire/release 发布）。
    inline BloomHash::BatchFn BloomHash::SlowResolve() noexcept {
        // 双检：可能已被其他线程解析完成。
        BatchFn already = impl_.load(std::memory_order_acquire);
        if (already) return already;

        Backend b = CurrentBackend();

        // 分支：仅 kAuto 尊重环境变量（显式 Configure 优先级更高）。
        if (b == Backend::kAuto) {
            if (const char* env = std::getenv("LSM_HASH_BACKEND")) {
                if (std::strcmp(env, "software") == 0)  b = Backend::kSoftware;
                else if (std::strcmp(env, "avx2") == 0) b = Backend::kAVX2;
            }
        }

        BatchFn f = nullptr;
        int resolved = 1;

        // 分支：偏好允许 AVX2 且编译进了 AVX2 代码且 CPU 实测支持，才选 AVX2。
        if (b == Backend::kAVX2 || b == Backend::kAuto) {
#if LSM_HASH_HAS_AVX2_CODE
            if (AVX2Available()) {
                f = &HashBatchAVX2;
                resolved = 2;
            }
#endif
        }
        // 兜底：标量路径任何平台可用。
        if (!f) {
            f = &HashBatchSoftware;
            resolved = 1;
        }

        // release 发布：与 Resolve 的 acquire load 配对。
        impl_.store(f, std::memory_order_release);
        resolved_.store(resolved, std::memory_order_release);
        return f;
    }

} // namespace lsm