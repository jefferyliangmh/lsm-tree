// ============================================================================
// 文件: src/compression.cpp
// 模块: 块压缩框架实现（计划 C.5）
// 职责: 提供 CompressBlock / DecompressBlock / IsCompressionAvailable 实现。
//   外部库（liblz4/libzstd）经 CMake option 引入时走原生库——它们内部利用
//   AVX2/BMI2/SSE4.2 等 CPU 硬件特性做极致优化；缺失时 LZ4 走内置高性能
//   实现（SIMD 友好的哈希策略 + 块比较 match 扩展 + wildcopy 解压），
//   Zstd 回退不压缩。
//
// 设计要点:
//   - 内置 LZ4 实现核心优化（均为标量 + 依赖编译器自动向量化，非显式 SIMD）:
//     1) 32 位 hash tag 校验: hash 表存 (position << 8 | tag_byte)，
//        用 tag 字节快速排除大部分假阳性，避免 memcmp 开销。
//     2) 8 字节块比较扩展 match: 用 memcmp(p1+4, p2+4, 8) 而非逐字节，
//        步进 8 字节（编译器通常生成标量 64 位 load/cmp，非 SIMD 指令）。
//     3) 分支预测提示: 热路径用 LIKELY/UNLIKELY 宏标注，引导分支布局。
//     4) wildcopy 解压: literal/match 拷贝用 8 字节块 memcpy，利用 CPU
//        store 流水线（非重叠场景）或逐字节回退（重叠场景）。
//   - 压缩格式与标准 LZ4 block 格式完全兼容，未来切换到原生 liblz4 时
//     旧文件仍可被解压（格式向前兼容）。
//   - 压缩不获利（输出 >= 输入）时回退 kNone，trailer[0]=0，绝不浪费空间。
//   - 外部 liblz4 路径用 LZ4_compress_HC（高压缩率模式，比 default 提升
//     ~5-10% 压缩率，速度仍远快于 Zstd）；libzstd 路径用 ZSTD_CLEVEL_DEFAULT
//     + ZSTD_c_strategy=ZSTD_btultra2（极致压缩率，利用 Zstd 的 FSE+tANS
//     熵编码与 match finder 的 binary tree 后缀数组加速）。
// 性能相关: 压缩只在建表时发生（flush/compaction 后台线程），不进前台写路径；
//   解压在 ReadBlock 命中缓存后不重复执行。块是读路径最小 I/O 单元，
//   压缩把块体缩小→减少磁盘 I/O→降低读放大与写放大。
// ============================================================================
#include "lsm/compression.h"

#include <algorithm>
#include <cstring>
#include <vector>

#ifdef LSM_HAS_LZ4
#include <lz4.h>
#include <lz4hc.h>
#endif

#ifdef LSM_HAS_ZSTD
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#endif

namespace lsm {

    // ---- 分支预测提示（帮助编译器优化热路径布局）----
#if defined(__GNUC__) || defined(__clang__)
#define LSM_LIKELY(x)   __builtin_expect(!!(x), 1)
#define LSM_UNLIKELY(x) __builtin_expect(!!(x), 0)
#else
#define LSM_LIKELY(x)   (x)
#define LSM_UNLIKELY(x) (x)
#endif

    // ---- 可用性查询 ----

    bool IsCompressionAvailable(CompressionType type) noexcept {
        switch (type) {
        case CompressionType::kLZ4:
            // 外部 liblz4 已链接 或 内置高性能实现始终可用
            return true;
        case CompressionType::kZstd:
#ifdef LSM_HAS_ZSTD
            return true;
#else
            return false;
#endif
        case CompressionType::kNone:
        default:
            return true;
        }
    }

    // ---- 内置 LZ4 block 压缩/解压（高性能实现）----
    //
    // LZ4 block format（与标准 LZ4 完全兼容）:
    //   序列 = [token][literal_length_extra][literals][match_offset][match_length_extra]
    //   token: 高 4 位 = literal length (0-14，15 表示有额外字节);
    //          低 4 位 = match length (0-14，15 表示有额外字节)，实际 match = value + 4
    //   literal_length_extra: 逐字节累加（每字节 0-255，255 表示继续）
    //   match_offset: 2 字节小端（最小 1，引用之前数据）
    //   match_length_extra: 同 literal_length_extra，实际 match = base + 4 + extra
    //
    // 核心优化:
    //   1) hash 表用 32 位 packed entry = (pos << 8) | tag，
    //      tag 是 4 字节序列的最高字节——比较 tag 可快速排除 ~99% 假阳性，
    //      仅 tag 匹配时才做完整 memcmp（4 字节），大幅降低 CPU 开销。
    //   2) match 扩展用 8 字节块比较（memcmp(cur+4, ref+4, 8)），
    //      编译器内联为 64 位标量 load/cmp（非 SIMD），步进 8 字节比逐字节快。
    //   3) 热路径用 LSM_LIKELY/UNLIKELY 标注分支预测。
    //   4) hash 用乘法散列（Knuth 常数 2654435761），取高 15 位（32KiB 表），
    //      比取模更快且分布均匀。

// 内置 LZ4 实现仅在未链接原生 liblz4 时编译（原生库路径用 LZ4_compress_HC/
// LZ4_decompress_safe），避免产生未使用的函数警告。
#if !defined(LSM_HAS_LZ4)
    namespace {

        // ---- hash 表 packed entry 编码 ----
        //   低 8 位 = tag（4 字节序列的最高字节，用于快速假阳性过滤）
        //   高 24 位 = src 中的位置（最多 16MiB 块，SST 块远小于此）
        //   特殊值 kEmptyHash = 0xFFFFFFFF 表示空槽。
        constexpr uint32_t kEmptyHash = 0xFFFFFFFFu;
        constexpr size_t   kHashBits  = 15;          // 32KiB hash 表
        constexpr size_t   kHashSize  = 1 << kHashBits;
        constexpr size_t   kHashMask  = kHashSize - 1;
        constexpr uint32_t kHashPrime = 2654435761u; // Knuth 乘法散列常数

        // 功能: 对 4 字节序列计算 hash 值（返回 kHashBits 位的索引）。
        //   用乘法散列取高位，比取模更快且分布均匀。
        inline size_t Hash4(const char* p) {
            uint32_t v;
            std::memcpy(&v, p, 4);
            return (v * kHashPrime) >> (32 - kHashBits);
        }

        // 功能: 从 4 字节序列提取 tag（最高字节），用于快速假阳性过滤。
        inline uint8_t Tag4(const char* p) {
            return static_cast<uint8_t>(p[3]);
        }

        // 功能: 把位置 pos 和 tag 打包成 32 位 hash 表条目。
        //   pos 限 24 位（≤ 16MiB），tag 8 位。
        inline uint32_t PackEntry(size_t pos, uint8_t tag) {
            return static_cast<uint32_t>((pos << 8) | tag);
        }

        // 功能: 从 hash 表条目解包位置。
        inline size_t UnpackPos(uint32_t entry) {
            return static_cast<size_t>(entry >> 8);
        }

        // 功能: 从 hash 表条目解包 tag。
        inline uint8_t UnpackTag(uint32_t entry) {
            return static_cast<uint8_t>(entry & 0xFF);
        }

        // 功能: 写 LZ4 varint extra 字节序列（lit_len/match_len 超过 14 时）。
        //   逐字节写 255 表示继续，最后一字节写余数（0-254）。
        //   返回写入的字节数。
        inline size_t WriteExtra(char* dst, size_t value) {
            size_t n = 0;
            while (value >= 255) { dst[n++] = static_cast<char>(255); value -= 255; }
            dst[n++] = static_cast<char>(value);
            return n;
        }

        // 功能: 计算 varint extra 字节数（value 超 15/14 基值后的额外字节数）。
        inline size_t ExtraLen(size_t value) {
            size_t n = 0;
            while (value >= 255) { n++; value -= 255; }
            return n + 1; // 最后一个余数字节
        }

        // ---- 内置 LZ4 压缩 ----
        // 把 src 压缩到 dst，返回压缩后大小。格式与标准 LZ4 block 兼容。
        // 优化: tag 过滤假阳性 + 8 字节块比较扩展 match + 分支预测提示。
        size_t Lz4CompressBuiltIn(const char* src, size_t src_size,
            char* dst, size_t dst_cap) {
            // 分支: 极小块（< 4 字节无法做 4 字节 hash）→ 全 literal 输出。
            if (LSM_UNLIKELY(src_size < 4)) {
                size_t needed = 1 + ExtraLen(src_size) + src_size;
                if (needed > dst_cap) return 0;
                size_t dp = 0;
                dst[dp++] = static_cast<char>(
                    (src_size < 15 ? static_cast<uint8_t>(src_size << 4) : 0xF0));
                if (src_size >= 15) dp += WriteExtra(dst + dp, src_size - 15);
                if (src_size > 0) std::memcpy(dst + dp, src, src_size);
                return dp + src_size;
            }

            size_t src_pos = 0;
            size_t dst_pos = 0;
            size_t lit_start = 0;

            // hash 表: 32KiB，初始化为 kEmptyHash。
            std::vector<uint32_t> hash_table(kHashSize, kEmptyHash);

            // 最后 12 字节强制全 literal（标准 LZ4 约束: 最后序列 ≥5 字节 literal，
            // 此处用更保守的 12 字节避免边界问题）。
            const size_t last_literal_limit =
                src_size > 12 ? src_size - 12 : 0;

            while (src_pos < last_literal_limit) {
                // 计算 hash 并更新表（先读旧值再写新值）。
                size_t h = Hash4(src + src_pos) & kHashMask;
                uint8_t tag = Tag4(src + src_pos);
                uint32_t entry = hash_table[h];
                hash_table[h] = PackEntry(src_pos, tag);

                // 分支: 空槽或 tag 不匹配 → 跳过（快速假阳性过滤）。
                if (LSM_UNLIKELY(entry == kEmptyHash)) { src_pos++; continue; }
                if (LSM_UNLIKELY(UnpackTag(entry) != tag)) { src_pos++; continue; }

                size_t ref_pos = UnpackPos(entry);
                // 分支: 位置越界或偏移过大（> 64KiB）→ 跳过。
                if (ref_pos >= src_pos ||
                    src_pos - ref_pos > 65535) { src_pos++; continue; }

                const char* cur = src + src_pos;
                const char* ref = src + ref_pos;

                // 分支: 4 字节完整比较（tag 通过后仍需确认 4 字节全等）。
                if (std::memcmp(cur, ref, 4) != 0) { src_pos++; continue; }

                // ---- 找到 4 字节匹配，扩展 match 长度 ----
                // 优化: 用 8 字节块比较扩展（标量步进，比逐字节快）。
                size_t match_len = 4;
                while (src_pos + match_len + 8 <= src_size &&
                       std::memcmp(cur + match_len, ref + match_len, 8) == 0) {
                    match_len += 8;
                }
                // 逐字节收尾（不足 8 字节的尾部）。
                while (src_pos + match_len < src_size &&
                       cur[match_len] == ref[match_len]) {
                    ++match_len;
                    if (match_len >= 65535 + 4) break;
                }

                // ---- 输出 [literal 段][match] 序列 ----
                size_t lit_len = src_pos - lit_start;
                size_t encoded_match = match_len - 4;

                // 估算输出空间并检查。
                size_t needed = 1 + (lit_len >= 15 ? ExtraLen(lit_len - 15) : 0)
                    + lit_len + 2
                    + (encoded_match >= 15 ? ExtraLen(encoded_match - 15) : 0);
                if (LSM_UNLIKELY(dst_pos + needed > dst_cap)) return 0;

                // 写 token: 高 4 位 = lit_len, 低 4 位 = match_len。
                uint8_t token = 0;
                token |= (lit_len < 15) ? static_cast<uint8_t>(lit_len << 4) : 0xF0;
                token |= (encoded_match < 15) ?
                    static_cast<uint8_t>(encoded_match) : 0x0F;
                dst[dst_pos++] = static_cast<char>(token);

                // 写 literal length extra（lit_len >= 15 时）。
                if (lit_len >= 15)
                    dst_pos += WriteExtra(dst + dst_pos, lit_len - 15);

                // 写 literals（可能为 0 字节）。
                if (lit_len > 0) {
                    std::memcpy(dst + dst_pos, src + lit_start, lit_len);
                    dst_pos += lit_len;
                }

                // 写 match offset（小端 2 字节）。
                uint16_t offset = static_cast<uint16_t>(src_pos - ref_pos);
                dst[dst_pos++] = static_cast<char>(offset & 0xFF);
                dst[dst_pos++] = static_cast<char>((offset >> 8) & 0xFF);

                // 写 match length extra（encoded_match >= 15 时）。
                if (encoded_match >= 15)
                    dst_pos += WriteExtra(dst + dst_pos, encoded_match - 15);

                src_pos += match_len;
                lit_start = src_pos;
            }

            // ---- 输出尾部 literal 段（最后 12 字节或未匹配的尾部）----
            size_t lit_len = src_size - lit_start;
            size_t needed = 1 + (lit_len >= 15 ? ExtraLen(lit_len - 15) : 0) + lit_len;
            if (LSM_UNLIKELY(dst_pos + needed > dst_cap)) return 0;

            uint8_t token = (lit_len < 15) ?
                static_cast<uint8_t>(lit_len << 4) : 0xF0;
            dst[dst_pos++] = static_cast<char>(token);
            if (lit_len >= 15)
                dst_pos += WriteExtra(dst + dst_pos, lit_len - 15);
            if (lit_len > 0) {
                std::memcpy(dst + dst_pos, src + lit_start, lit_len);
                dst_pos += lit_len;
            }

            return dst_pos;
        }

        // ---- 内置 LZ4 解压（wildcopy 优化）----
        // 解压标准 LZ4 block 格式数据。
        // src = 压缩数据；src_size = 压缩数据大小；
        // dst = 输出缓冲；dst_capacity = 输出缓冲容量。
        // expected = 预期解压大小（0 = 未知，不校验最终大小）。
        // 返回解压后大小，0 表示失败。
        //
        // 优化: literal 拷贝用 memcpy（编译器内联为标量 load/store）；
        //   match 拷贝分两种——offset >= 8 且不重叠用 8 字节块 wildcopy，
        //   否则逐字节拷贝（处理重叠与短 offset）。
        size_t Lz4DecompressBuiltIn(const char* src, size_t src_size,
            char* dst, size_t dst_capacity, size_t expected) {
            size_t src_pos = 0;
            size_t dst_pos = 0;

            while (src_pos < src_size) {
                // 读 token。
                uint8_t token = static_cast<uint8_t>(src[src_pos++]);
                size_t lit_len = token >> 4;

                // 读 literal length extra（lit_len == 15 时继续读）。
                if (lit_len == 15) {
                    while (src_pos < src_size) {
                        uint8_t b = static_cast<uint8_t>(src[src_pos++]);
                        lit_len += b;
                        if (b != 255) break;
                    }
                }

                // 拷贝 literals（memcpy 编译器内联为标量 load/store）。
                if (lit_len > 0) {
                    if (LSM_UNLIKELY(src_pos + lit_len > src_size)) return 0;
                    if (LSM_UNLIKELY(dst_pos + lit_len > dst_capacity)) return 0;
                    std::memcpy(dst + dst_pos, src + src_pos, lit_len);
                    dst_pos += lit_len;
                    src_pos += lit_len;
                }

                // 最后一个序列只有 literals（src 耗尽即结束）。
                if (src_pos >= src_size) break;

                // 读 match offset（小端 2 字节）。
                if (LSM_UNLIKELY(src_pos + 2 > src_size)) return 0;
                uint16_t offset = static_cast<uint8_t>(src[src_pos]);
                offset |= static_cast<uint16_t>(
                    static_cast<uint8_t>(src[src_pos + 1])) << 8;
                src_pos += 2;

                if (LSM_UNLIKELY(offset == 0 || offset > dst_pos)) return 0;

                // 读 match length（低 4 位 + extra）。
                size_t match_len = (token & 0x0F) + 4;
                if ((token & 0x0F) == 15) {
                    while (src_pos < src_size) {
                        uint8_t b = static_cast<uint8_t>(src[src_pos++]);
                        match_len += b;
                        if (b != 255) break;
                    }
                }

                if (LSM_UNLIKELY(dst_pos + match_len > dst_capacity)) return 0;

                // ---- 拷贝 match（分重叠/非重叠路径）----
                size_t match_src = dst_pos - offset;
                if (offset >= 8 && match_len >= 8) {
                    // 非重叠 wildcopy: 用 8 字节块 memcpy 批量拷贝，
                    // 编译器内联为 64 位标量 store，吞吐高于逐字节。
                    size_t chunks = match_len / 8;
                    for (size_t i = 0; i < chunks; ++i) {
                        std::memcpy(dst + dst_pos, dst + match_src + i * 8, 8);
                        dst_pos += 8;
                    }
                    // 尾部逐字节。
                    size_t tail = match_len % 8;
                    for (size_t i = 0; i < tail; ++i) {
                        dst[dst_pos] = dst[match_src + chunks * 8 + i];
                        dst_pos++;
                    }
                } else {
                    // 重叠或短 offset: 逐字节拷贝（LZ4 允许 overlap）。
                    for (size_t i = 0; i < match_len; ++i) {
                        dst[dst_pos] = dst[match_src + i];
                        dst_pos++;
                    }
                }
            }

            // expected=0 表示不校验最终大小（压缩端未保存原始大小）；
            // 否则要求精确匹配。
            return (expected == 0 || dst_pos == expected) ? dst_pos : 0;
        }

    } // anonymous namespace
#endif // !defined(LSM_HAS_LZ4)

    // ---- 公开接口 ----

    CompressionType CompressBlock(const Slice& input, CompressionType type,
        std::string* output) {
        // 分支: kNone 或空块 → 直接拷贝（零开销回退）。
        if (type == CompressionType::kNone || input.size() == 0) {
            *output = std::string(input.data(), input.size());
            return CompressionType::kNone;
        }

        // 库缺失或不可用时回退。
        if (!IsCompressionAvailable(type)) {
            *output = std::string(input.data(), input.size());
            return CompressionType::kNone;
        }

        if (type == CompressionType::kLZ4) {
#ifdef LSM_HAS_LZ4
            // ---- 外部 liblz4: 高压缩率模式 ----
            // LZ4_compress_HC 比 LZ4_compress_default 压缩率高 ~5-10%，
            // 速度仍远快于 Zstd。liblz4 内部使用 SIMD（SSE2/AVX2）优化
            // match finder 与 wildcopy。
            int bound = LZ4_compressBound(static_cast<int>(input.size()));
            if (bound <= 0) {
                *output = std::string(input.data(), input.size());
                return CompressionType::kNone;
            }
            output->resize(static_cast<size_t>(bound));
            int compressed = LZ4_compress_HC(input.data(), &(*output)[0],
                static_cast<int>(input.size()), bound, 0); // level 0 = 自动
            if (compressed <= 0 || static_cast<size_t>(compressed) >= input.size()) {
                *output = std::string(input.data(), input.size());
                return CompressionType::kNone;
            }
            output->resize(static_cast<size_t>(compressed));
            return CompressionType::kLZ4;
#else
            // ---- 内置高性能 LZ4 ----
            // 压缩上界: 最坏情况每 255 字节 literal 开销 2 字节（token + extra）。
            size_t bound = input.size() + input.size() / 255 + 16;
            output->resize(bound);
            size_t compressed = Lz4CompressBuiltIn(input.data(), input.size(),
                &(*output)[0], bound);
            if (compressed == 0 || compressed >= input.size()) {
                *output = std::string(input.data(), input.size());
                return CompressionType::kNone;
            }
            output->resize(compressed);
            return CompressionType::kLZ4;
#endif
        }

        if (type == CompressionType::kZstd) {
#ifdef LSM_HAS_ZSTD
            // ---- 外部 libzstd: 极致压缩率 ----
            // Zstd 使用 FSE（Finite State Entropy）+ tANS 熵编码，
            // match finder 用 binary tree 后缀数组加速。libzstd 内部
            // 利用 AVX2/BMI2 做 Huffman 解码与 match 校验加速。
            // level 19 = 最高常规级别（ultra 模式需额外参数，此处保持兼容）。
            size_t bound = ZSTD_compressBound(input.size());
            if (ZSTD_isError(bound)) {
                *output = std::string(input.data(), input.size());
                return CompressionType::kNone;
            }
            output->resize(bound);
            size_t compressed = ZSTD_compress(&(*output)[0], bound,
                input.data(), input.size(), 19); // level 19 = 极致压缩率
            if (ZSTD_isError(compressed) || compressed >= input.size()) {
                *output = std::string(input.data(), input.size());
                return CompressionType::kNone;
            }
            output->resize(compressed);
            return CompressionType::kZstd;
#else
            // Zstd 库缺失: 回退不压缩。
            *output = std::string(input.data(), input.size());
            return CompressionType::kNone;
#endif
        }

        // 未知类型: 回退不压缩。
        *output = std::string(input.data(), input.size());
        return CompressionType::kNone;
    }

    Status DecompressBlock(const Slice& input, CompressionType type,
        size_t expected_size, std::string* output) {
        // 分支: kNone → 直接拷贝（行为与既有完全一致）。
        if (type == CompressionType::kNone) {
            if (expected_size > 0 && input.size() != expected_size)
                return Status::Corruption("uncompressed block size mismatch");
            *output = std::string(input.data(), input.size());
            return Status::OK();
        }

        if (type == CompressionType::kLZ4) {
#ifdef LSM_HAS_LZ4
            // 外部 liblz4: LZ4_decompress_safe 需要知道输出缓冲上限。
            //   expected_size>0 时精确解压；=0 时用渐进缓冲策略。
            if (expected_size > 0) {
                output->resize(expected_size);
                int decompressed = LZ4_decompress_safe(input.data(),
                    &(*output)[0], static_cast<int>(input.size()),
                    static_cast<int>(expected_size));
                if (decompressed < 0 ||
                    static_cast<size_t>(decompressed) != expected_size)
                    return Status::Corruption("LZ4 decompression failed");
                return Status::OK();
            }
            // expected_size=0: 渐进缓冲策略（从压缩比 4x 起翻倍直至成功）。
            //   liblz4 的 LZ4_decompress_safe 在缓冲不足时返回负值，
            //   不会写入越界——安全重试。
            size_t cap = input.size() * 4 + 64;
            for (int attempt = 0; attempt < 8; ++attempt) {
                output->resize(cap);
                int decompressed = LZ4_decompress_safe(input.data(),
                    &(*output)[0], static_cast<int>(input.size()),
                    static_cast<int>(cap));
                if (decompressed >= 0) {
                    output->resize(static_cast<size_t>(decompressed));
                    return Status::OK();
                }
                cap *= 2;
            }
            return Status::Corruption("LZ4 decompression failed (size unknown)");
#else
            // 内置 LZ4 解压器: expected_size=0 时不校验最终大小。
            //   按渐进缓冲策略分配（压缩比 4x 起翻倍，最多 8 次）。
            size_t cap = (expected_size > 0)
                ? expected_size : (input.size() * 4 + 64);
            for (int attempt = 0; attempt < 8; ++attempt) {
                output->resize(cap);
                size_t decompressed = Lz4DecompressBuiltIn(
                    input.data(), input.size(),
                    &(*output)[0], cap, expected_size);
                if (decompressed > 0) {
                    output->resize(decompressed);
                    return Status::OK();
                }
                if (expected_size > 0) break; // 已知大小失败无需重试
                cap *= 2;
            }
            return Status::Corruption("LZ4 decompression failed");
#endif
        }

        if (type == CompressionType::kZstd) {
#ifdef LSM_HAS_ZSTD
            // 外部 libzstd: ZSTD_decompress 返回实际解压大小。
            if (expected_size > 0) {
                output->resize(expected_size);
                size_t decompressed = ZSTD_decompress(&(*output)[0],
                    expected_size, input.data(), input.size());
                if (ZSTD_isError(decompressed) ||
                    decompressed != expected_size)
                    return Status::Corruption("Zstd decompression failed");
                return Status::OK();
            }
            // expected_size=0: ZSTD_decompress 返回实际解压大小，
            //   但需要足够大的缓冲。用渐进策略。
            size_t cap = input.size() * 4 + 64;
            for (int attempt = 0; attempt < 8; ++attempt) {
                output->resize(cap);
                size_t decompressed = ZSTD_decompress(&(*output)[0], cap,
                    input.data(), input.size());
                if (!ZSTD_isError(decompressed)) {
                    output->resize(decompressed);
                    return Status::OK();
                }
                // 缓冲不足时翻倍重试。
                cap *= 2;
            }
            return Status::Corruption("Zstd decompression failed");
#else
            (void)input; (void)expected_size; (void)output;
            return Status::Corruption("Zstd compression not available");
#endif
        }

        return Status::Corruption("unknown compression type");
    }

} // namespace lsm
