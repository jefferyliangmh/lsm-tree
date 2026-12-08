// ============================================================================
// 文件: include/lsm/compression.h
// 模块: 块压缩框架（计划 C.5，对标 RocksDB Compression）
// 职责: 定义压缩类型枚举与压缩/解压接口。TableBuilder 按配置压缩数据块
//   体，trailer 首字节记录压缩类型；TableReader 按类型分派解压。
//
// 设计要点:
//   - 压缩类型 0 = 不压缩（默认，与既有 trailer 逐字节一致）。
//   - 类型 1 = LZ4，类型 2 = Zstd——只使用 trailer 已预留的类型字节，
//     不改 footer/魔数/块布局，旧文件（type=0）继续可读（格式兼容）。
//   - CRC 覆盖压缩后字节（与现 trailer 语义一致：trailer 保护落盘字节）。
//   - 外部库经 CMake option 引入: 找到 liblz4/libzstd 时定义 LSM_HAS_LZ4/
//     LSM_HAS_ZSTD 编译宏，链接对应库——原生库内部利用 AVX2/BMI2/SSE4.2
//     等 CPU 硬件特性做极致优化；缺失时 LZ4 走内置高性能实现（标量乘法散列 +
//     tag 假阳性过滤 + 8 字节块比较扩展 match + wildcopy 解压，依赖编译器自动
//     向量化而非显式 SIMD 指令），Zstd 回退不压缩。
//   - 压缩不获利（压缩后 >= 原始大小）时自动回退 type=0，避免浪费空间。
// 性能相关: 压缩 CPU 开销只在 flush/compaction 建表时发生，不进前台写路径；
//   读路径解压在 ReadBlock 内，命中缓存后不重复解压。
// 注意事项: 压缩类型枚举值是磁盘格式常量，禁止改动（旧 SST 须可读）。
// ============================================================================
#pragma once
#include <cstdint>
#include <string>
#include "lsm/slice.h"
#include "lsm/status.h"

namespace lsm {

    // 块压缩类型（trailer 首字节值）。磁盘格式常量，禁止改动。
    // 0 = 不压缩（默认，与既有行为逐字节一致）。
    enum class CompressionType : uint8_t {
        kNone = 0,   // 不压缩（默认；trailer[0]=0，与既有格式逐字节一致）
        kLZ4  = 1,   // LZ4 块压缩（年轻层可选；速度快、压缩率中等）
        kZstd = 2    // Zstd 块压缩（底层推荐；压缩率高、速度适中）
    };

    // 功能: 枚举 → 展示名。未知值回落 "none"。无状态，可并发。
    inline const char* CompressionTypeName(CompressionType type) noexcept {
        switch (type) {
        case CompressionType::kLZ4:  return "lz4";
        case CompressionType::kZstd: return "zstd";
        case CompressionType::kNone:
        default: return "none";
        }
    }

    // 功能: 尝试用指定类型压缩块体。
    // 参数: input 原始块体字节；type 目标压缩类型；output 出参压缩后字节。
    // 返回: 实际使用的压缩类型——压缩获利（output.size() < input.size()）
    //   时返回 type；不获利或库缺失时返回 kNone 且 output = input（逐字节回退）。
    // 线程安全: 纯函数（无共享状态），可并发调用。
    CompressionType CompressBlock(const Slice& input, CompressionType type,
        std::string* output);

    // 功能: 按压缩类型解压块体。
    // 参数: input 压缩后字节；type 压缩类型（trailer 首字节）；expected_size
    //   原始块体大小（索引项记录的 handle.size，用于预分配与校验）。
    //   output 出参解压后字节。
    // 返回: OK / Corruption（类型不支持或解压失败）。
    // 线程安全: 纯函数，可并发调用。
    Status DecompressBlock(const Slice& input, CompressionType type,
        size_t expected_size, std::string* output);

    // 功能: 运行期查询某压缩类型是否可用（库已链接）。
    //   true = 可用；false = 库缺失，CompressBlock 会回退 kNone。
    // 线程安全: 只读全局标志，可并发。
    bool IsCompressionAvailable(CompressionType type) noexcept;

} // namespace lsm
