// ============================================================================
// 文件: include/lsm/bloom.h
// 模块: Bloom filter（构建 / 查询 / 学习型前缀包装）
// 职责: 为每张 SST 构建与查询布隆过滤器，在点查前过滤掉不存在的 key，
//   避免无效磁盘读，是读放大控制的核心。
//
// 设计要点:
//   - 双哈希探测: 一次 64 位 BloomHash 拆成 h1(低32)/h2(高32)，
//     第 i 个探测位 = (h1 + i*delta) % bits（delta 由 h2 旋转得到），
//     等价 k 个独立哈希但只算一次哈希（Kirsch-Mitzenmacher 优化）。
//   - bits_per_key 决定每 key 分配的位数；探测次数 k ≈ bits_per_key*ln2
//     （代码取 0.69 倍），钳制在 [1,30]；10 bits/key 时理论 FPR ≈ 1%。
//   - 查询侧 FastMod（乘法逆元替代取模）+ 批量算位置一次性预取 + 标量
//     提前退出；构建侧 AddBatch/HashBatch 走 AVX2 4 路并行哈希。
//   - 学习型包装（LRNB）: 精确 2 字节前缀集合（无假阴性）置于经典位图前，
//     前缀基数过高时退回纯 Bloom。
// 性能相关: MightContain 是每次 SST 点查的第一道关卡，纳秒级判定省下毫秒级 I/O。
// 注意事项: 位图尾字节存 k、LRNB 头布局均为磁盘格式，禁止改动（有逐字节回归守护）。
//   BloomFilter 构造后不可变，可并发查询；BloomBuilder 仅构建线程单独使用。
// ============================================================================
#pragma once
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <string>
#include <utility>
#include <vector>
#include "lsm/slice.h"
#include "lsm/hash_avx2.h"

namespace lsm {

// 软件预取宏：GCC/Clang 下把地址预取进 L1（读、时间局部性 3）；
// MSVC 等无对应内建时退化为空操作，探测仍正确只是少了预取收益。
#if defined(__GNUC__) || defined(__clang__)
#define LSM_PREFETCH_T0(addr) __builtin_prefetch((addr), 0, 3)
#else
#define LSM_PREFETCH_T0(addr) ((void)0)
#endif

    // 布隆构建器：先收集全部 key 的 64 位哈希，Finish 时才知道总位数并置位。
    // 线程安全: 非线程安全，仅由单个构建线程（TableBuilder）使用。
    class BloomBuilder {
    public:
        // 参数: bits_per_key 每个 key 分配的位数（来自 Options，默认 10）。
        // 原理: 最优探测次数 k = bits_per_key * ln2 ≈ 0.69 倍，钳制 [1,30]
        //   （上限 30 与查询侧 pos[30] 栈数组容量对应）。
        explicit BloomBuilder(int bits_per_key) : bits_per_key_(bits_per_key) {
            k_ = static_cast<int>(bits_per_key * 0.69);
            if (k_ < 1)  k_ = 1;
            if (k_ > 30) k_ = 30;
        }

        // 单条添加：走 HashOne（内部 count=1 标量路径）
        void Add(const Slice& key) {
            uint64_t h64 = BloomHash::HashOne(key.data(), key.size());
            hashes_.push_back(h64);
        }

        // ★ 批量添加：一次触发 AVX2 4 路并行哈希
        // 功能: 对一批 user_key 批量计算 64 位哈希后追加；空批直接返回。
        // 原理: 摊薄函数指针分派与循环开销，长 key 批量下显著快于逐条 Add。
        void AddBatch(const std::vector<Slice>& keys) {
            size_t n = keys.size();
            if (n == 0) return;

            std::vector<const char*> ptrs(n);
            std::vector<size_t> lens(n);
            for (size_t i = 0; i < n; ++i) {
                ptrs[i] = keys[i].data();
                lens[i] = keys[i].size();
            }
            std::vector<uint64_t> h64s(n);
            BloomHash::HashBatch(ptrs.data(), lens.data(), n, h64s.data());

            hashes_.reserve(hashes_.size() + n);
            for (size_t i = 0; i < n; ++i) hashes_.push_back(h64s[i]);
        }

        // 直接添加已计算的 64 位哈希（TableBuilder 用）
        void AddRaw(uint64_t h64) {
            hashes_.push_back(h64);
        }

        // 功能: 生成位图字节串（末尾追加 1 字节 k），无 key 时返回空串。
        // 原理: 总位数 = key 数 * bits_per_key（至少 64，向上取整到整字节）；
        //   每个哈希用双哈希序列 h1 + i*delta 置 k 个位。构建侧用 % 取模即可
        //   （一次性成本），查询侧才用 FastMod 优化。
        // 返回: 磁盘格式的过滤器字节（布局禁止改动，有逐字节回归守护）。
        // 线程安全: const 只读，不修改 hashes_。
        std::string Finish() const {
            if (hashes_.empty()) return {};
            size_t bits = hashes_.size() * static_cast<size_t>(bits_per_key_);
            if (bits < 64) bits = 64;
            size_t bytes = (bits + 7) / 8;
            bits = bytes * 8;

            std::string out(bytes, '\0');
            // 逐 key 置位：双哈希探测，构建/查询两侧序列必须完全一致
            for (uint64_t h64 : hashes_) {
                uint32_t h1 = static_cast<uint32_t>(h64);
                uint32_t h2 = static_cast<uint32_t>(h64 >> 32);
                uint32_t delta = (h2 >> 17) | (h2 << 15);   // h2 循环移位，打散相邻探测
                uint32_t x = h1;
                for (int i = 0; i < k_; ++i) {
                    size_t pos = x % bits;
                    out[pos / 8] = static_cast<char>(out[pos / 8] | (1 << (pos % 8)));
                    x += delta;
                }
            }
            out.push_back(static_cast<char>(k_));   // 尾字节存 k，读取端据此还原探测次数
            return out;
        }

        size_t NumKeys() const noexcept { return hashes_.size(); }   // 已收集 key 数

    private:
        int bits_per_key_;              // 每 key 位数（构造后不变）
        int k_;                         // 探测次数（构造后不变，[1,30]）
        std::vector<uint64_t> hashes_;  // 各 key 的 64 位哈希；仅构建线程访问
    };

    // 学习型过滤器包装：精确的 2 字节前缀集合（无假阴性）+ 经典 Bloom。
    // 前缀基数太高时退回纯 Bloom，避免包装比位图还大。
    // 功能: 从 key_blob 的 spans 提取每个 key 的前 2 字节（小端 u16），排序去重
    //   后生成 "LRNB" + u16 count + 前缀数组 + 经典位图 的包装字节串。
    // 参数: classic 经典位图；key_blob 全部 user_key 连续字节；spans 各 key 的
    //   (偏移,长度)。返回: 包装结果；以下情况原样返回 classic（放弃包装）：
    //   输入为空 / 前缀数为 0 或 >4096 / key 数 >32 且前缀数组比 key 数的一半还大。
    // 线程安全: 纯函数，可并发。输出为磁盘格式，布局禁止改动（有逐字节回归守护）。
    inline std::string WrapLearnedBloom(const std::string& classic,
        const std::string& key_blob,
        const std::vector<std::pair<size_t, size_t>>& spans) {
        if (classic.empty() || spans.empty()) return classic;
        std::vector<uint16_t> prefixes;
        prefixes.reserve(spans.size());
        for (const auto& span : spans) {
            if (span.first > key_blob.size() || span.second > key_blob.size() - span.first)
                continue;
            const char* p = key_blob.data() + span.first;
            uint16_t prefix = 0;
            if (span.second >= 2) {
                prefix = static_cast<uint16_t>(static_cast<uint8_t>(p[0])) |
                    (static_cast<uint16_t>(static_cast<uint8_t>(p[1])) << 8);
            } else if (span.second == 1) {
                prefix = static_cast<uint8_t>(p[0]);
            }
            prefixes.push_back(prefix);
        }
        std::sort(prefixes.begin(), prefixes.end());
        prefixes.erase(std::unique(prefixes.begin(), prefixes.end()), prefixes.end());
        if (prefixes.empty() || prefixes.size() > 4096) return classic;
        if (spans.size() > 32 && prefixes.size() * 2 > spans.size()) return classic;

        std::string out;
        out.reserve(6 + prefixes.size() * 2 + classic.size());
        out.append("LRNB", 4);
        const uint16_t count = static_cast<uint16_t>(prefixes.size());
        out.append(reinterpret_cast<const char*>(&count), sizeof(count));
        out.append(reinterpret_cast<const char*>(prefixes.data()), prefixes.size() * sizeof(uint16_t));
        out.append(classic);
        return out;
    }

    // 功能: 提取 key 前 2 字节为小端 u16（长度 1 取单字节，空键取 0），
    //   与 WrapLearnedBloom 的前缀编码完全一致，供查询侧二分精确前缀集合。
    // 线程安全: 纯函数，可并发。
    inline uint16_t BloomKeyPrefix(const Slice& key) noexcept {
        if (key.size() >= 2) {
            return static_cast<uint16_t>(static_cast<uint8_t>(key.data()[0])) |
                (static_cast<uint16_t>(static_cast<uint8_t>(key.data()[1])) << 8);
        }
        if (key.size() == 1) return static_cast<uint8_t>(key.data()[0]);
        return 0;
    };

    // ============================================================================
    // BloomFilter：FastMod + 预取流水线
    //
    // 关键优化：
    //   1. FastMod：用乘法逆元替代 % bits（30 cycle → 3 cycle）
    //   2. 批量算位置 → 一次性预取 → 标量检查（保持提前退出）
    //   3. 不做 AVX2 gather（实测比标量慢，且无法提前退出）
    //
    // 数学保证（bits < 2^31 时）：
    //   reciprocal = 2^32 / bits
    //   q = (x * reciprocal) >> 32，误差 <= 1
    //   r = x - q * bits，最多修正一次
    //   实际 Bloom 大小 ~178KB × 8 = 1.4M bit，远小于 2^31，安全
    // ============================================================================
    // 线程安全: 构造后不可变，MightContain 可多线程并发调用。
    class BloomFilter {
    public:
        // 默认构造为空过滤器：MightContain 恒 true（保守放行，不产生假阴性）。
        BloomFilter() = default;

        // 功能: 接管磁盘上的过滤器字节并解析（可选 LRNB 前缀包装 + 经典位图）。
        // 原理: 预计算 bits 的乘法逆元 bits_reciprocal_ = 2^32/bits，
        //   查询时用 FastMod 免去硬件除法。
        // 注意: 任何布局不合法（k 越界、bits 为 0 或 >2^31、LRNB 头损坏）都
        //   降级为"空过滤器/恒可能存在"，宁可多读盘也绝不产生假阴性。
        explicit BloomFilter(std::string data) : data_(std::move(data)) {
            if (data_.size() >= 6 && std::memcmp(data_.data(), "LRNB", 4) == 0) {
                uint16_t count = 0;
                std::memcpy(&count, data_.data() + 4, sizeof(count));
                const size_t header = 6 + static_cast<size_t>(count) * 2;
                const bool plausible = count > 0 && count <= 4096 &&
                    header < data_.size() && data_.size() - header >= 2 &&
                    static_cast<uint8_t>(data_.back()) >= 1 &&
                    static_cast<uint8_t>(data_.back()) <= 30;
                if (!plausible) {
                    // 魔数命中但布局不合法：当作“可能存在”，避免把包装字节当成位图产生假阴性。
                    data_.clear();
                    return;
                }
                prefixes_.resize(count);
                std::memcpy(prefixes_.data(), data_.data() + 6, prefixes_.size() * sizeof(uint16_t));
                learned_ = true;
                data_.erase(0, header);
            }
            if (data_.empty()) return;
            int k = static_cast<uint8_t>(data_.back());
            if (k > 30) return;
            k_ = k;
            uint64_t bits64 = (data_.size() - 1) * 8;
            if (bits64 == 0 || bits64 > 0x7FFFFFFFull) return;
            bits_ = static_cast<uint32_t>(bits64);
            bits_reciprocal_ = static_cast<uint32_t>((1ULL << 32) / bits_);
        }

        // 功能: 判定 key 是否"可能存在"。false=确定不存在（可跳过该 SST 的磁盘读）；
        //   true=可能存在（含假阳性），需要继续查块。
        // 原理: 学习型先二分精确前缀集合（前缀不在集合 ⇒ 确定不存在，无假阴性）；
        //   再走经典双哈希 k 次探测：批量算位置（FastMod 无除法）→ 一次性预取
        //   全部目标字节 → 标量检查，任一位为 0 立即提前退出。
        // 线程安全: const 只读，可并发调用；这是每次点查的第一道关卡（热点）。
        bool MightContain(const Slice& key) const {
            // 学习型快路径：精确前缀集合不含该前缀 ⇒ 确定不存在
            if (learned_ &&
                !std::binary_search(prefixes_.begin(), prefixes_.end(), BloomKeyPrefix(key)))
                return false;
            // 空/非法过滤器保守放行，避免假阴性
            if (data_.empty() || k_ == 0 || bits_ == 0) return true;

            uint64_t h64 = BloomHash::HashOne(key.data(), key.size());
            uint32_t h1 = static_cast<uint32_t>(h64);
            uint32_t h2 = static_cast<uint32_t>(h64 >> 32);
            uint32_t delta = (h2 >> 17) | (h2 << 15);

            const char* base = data_.data();
            const uint32_t bits = bits_;
            const uint32_t recip = bits_reciprocal_;

            // 批量算位置（无除法）
            uint32_t pos[30];
            uint32_t x = h1;
            for (int i = 0; i < k_; ++i) {
                pos[i] = FastMod(x, bits, recip);
                x += delta;
            }

            // 一次性预取
            for (int i = 0; i < k_; ++i) {
                LSM_PREFETCH_T0(base + pos[i] / 8);
            }

            // 标量检查，支持提前退出
            for (int i = 0; i < k_; ++i) {
                if (!(base[pos[i] / 8] & (1 << (pos[i] % 8)))) return false;
            }
            return true;
        }

        bool Empty() const noexcept { return data_.empty(); }   // 是否空过滤器（恒放行）

    private:
        // 功能: 计算 x % bits，用乘法逆元替代硬件除法（约 30 cycle → 3 cycle）。
        // 原理: q = (x * recip) >> 32 是商的估计（recip = 2^32/bits，误差 ≤ 1），
        //   r = x - q*bits 后至多修正一次；bits < 2^31 时数学上保证正确。
        // 线程安全: 纯函数，可并发。
        static inline uint32_t FastMod(uint32_t x, uint32_t bits, uint32_t recip) {
            uint32_t q = static_cast<uint32_t>(
                (static_cast<uint64_t>(x) * recip) >> 32);
            uint32_t r = x - q * bits;
            if (r >= bits) r -= bits;
            return r;
        }

        // 以下成员构造后不可变，读者无锁并发访问。
        std::string data_;                // 经典位图字节（尾字节为 k；LRNB 头已剥离）
        std::vector<uint16_t> prefixes_;  // 学习型精确前缀集合（升序，供二分）
        uint32_t    bits_ = 0;            // 位图总位数（< 2^31，FastMod 前提）
        uint32_t    bits_reciprocal_ = 0; // 乘法逆元 = 2^32 / bits_（预计算）
        int         k_ = 0;               // 探测次数（来自位图尾字节，[1,30]）
        bool        learned_ = false;     // 是否带 LRNB 前缀包装
    };

} // namespace lsm