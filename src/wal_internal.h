// ============================================================================
// 文件: src/wal_internal.h
// 模块: WAL v2 磁盘格式常量与小端编解码辅助（内部头，非安装交付物）
// 职责: wal.cpp 与 wal_recover.cpp 共享的 v2 格式常量与字节序转换。
//
// 注意: 本头仅用于 WAL 各实现文件内部共享，不对外暴露（不放入 include/lsm）。
// ============================================================================
#pragma once
#include <cstdint>

namespace lsm {
namespace wal_detail {

    // ★ v2 格式常量组：禁改（test_p1 逐字节守护）。
    constexpr uint32_t kWalV2Flag = 0x80000000u;  // len 最高位：v2 标志，兼作单条尺寸上限
    constexpr uint8_t  kWalV2Marker = 0xFF;       // payload 首字节魔数
    constexpr uint8_t  kWalV2Version = 2;         // 格式版本号
    // v2 payload 固定头：marker(1) + version(1) + type(1) + seq(8) + klen(4) + vlen(4)
    constexpr size_t   kV2HeaderSize = 19;

    // 从小端字节读 u32（恢复路径用；先转 uint8_t 避免符号扩展）。
    inline uint32_t GetU32LE(const char* data) {
        uint32_t value = 0;
        for (unsigned i = 0; i < 4; ++i)
            value |= static_cast<uint32_t>(static_cast<uint8_t>(data[i])) << (8 * i);
        return value;
    }

    // 从小端字节读 u64。
    inline uint64_t GetU64LE(const char* data) {
        uint64_t value = 0;
        for (unsigned i = 0; i < 8; ++i)
            value |= static_cast<uint64_t>(static_cast<uint8_t>(data[i])) << (8 * i);
        return value;
    }

} // namespace wal_detail
} // namespace lsm
