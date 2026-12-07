// ============================================================================
// 文件: include/lsm/internal_key.h
// 模块: 内部键（internal_key）编解码与比较
// 职责: 定义 user_key + 8 字节 tag(seq<<8 | type) 的打包格式，提供全库统一的
//   排序规则与 SIMD 加速比较，是 memtable 与 SST 共用的键序基础。
//
// 设计要点:
//   - 打包: 尾部 8 字节 = (seq << 8) | ValueType，大端存储（磁盘格式相关）。
//   - 排序: user_key 升序 → seq 降序 → type 降序；同一 user_key 最新版本排最前，
//     点查/归并只需取第一条即为最新值（新值优先）。
//   - CompareUserKeys（5.3）: 直接比较 Slice，避免 ToString 拷贝；
//     ≥16 字节的公共长度用 SSE2 一次比 16 字节，短键走 memcmp。
//   - 本文件还承载少量跨模块内联工具：CPU pause、ctz/bswap、FNV-1a 分片哈希。
// 性能相关: 键比较是读路径与 compaction 的最热点，SIMD + 零拷贝直接决定吞吐。
// 注意事项: tag 的 8 字节大端布局与 ValueType 取值是磁盘格式的一部分，禁止改动
//   （有逐字节回归守护）。所有函数为纯函数/无共享状态，可并发调用。
// ============================================================================
#pragma once
#include <cstdint>
#include <cstring>
#include <string>
#include "lsm/slice.h"

// ============================================================================
// 平台与编译器检测
//
// LSM_IK_HAS_SSE2: x86/x64 上置 1，启用 CompareUserKeys 的 SSE2 快路径；
// 其它架构置 0，自动退回 memcmp 软件路径，保证可移植（运行时不依赖 AVX）。
// ============================================================================
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__) || defined(_M_IX86)
#include <immintrin.h>
#define LSM_IK_HAS_SSE2 1
#else
#define LSM_IK_HAS_SSE2 0
#endif

// 自旋等待用的 CPU 暂停指令。x86-64 上 _mm_pause 让出流水线资源、
// 降低自旋对同核超线程的挤占；其它架构退化为空操作（自旋仍受时限约束）。
#if defined(__x86_64__) || defined(_M_X64) || defined(__SSE2__)
#define LSM_CPU_PAUSE() _mm_pause()
#else
#define LSM_CPU_PAUSE() ((void)0)
#endif

// ctz / bswap 的编译器内建封装：
//   LSM_CountTrailingZeros32(x): 返回最低位 1 的下标（x==0 时结果未定义，
//     调用方保证非零，如 CompareUserKeys 中的 ~eq_mask & 0xFFFF）。
//   LSM_BSWAP64(x): 64 位字节序翻转，用于大端 tag 的编解码。
#if defined(_MSC_VER)
#include <intrin.h>
#include <stdlib.h>
inline int LSM_CountTrailingZeros32(uint32_t x) {
    unsigned long idx;
    _BitScanForward(&idx, x);
    return static_cast<int>(idx);
}
#define LSM_BSWAP64(x) _byteswap_uint64(x)
#else
inline int LSM_CountTrailingZeros32(uint32_t x) {
    return __builtin_ctz(x);
}
#define LSM_BSWAP64(x) __builtin_bswap64(x)
#endif

namespace lsm {

    // 记录类型枚举（internal key tag 的 type 字段，磁盘格式）。
    // tag 格式: (seq << 8) | ValueType，大端存储，8 字节。seq 占高 56 位，type 占低 8 位。
    // 排序规则: user_key 升序 → seq 降序 → type 降序（CompareInternal）。
    //
    // 取值说明（type 降序排列，值大者排前）:
    //   kValue       =1  正常值
    //   kDeletion    =0  单 key 删除墓碑
    //
    // 注意: merge operand 与 range tombstone 不进 internal key 序列，而是通过
    //   独立的 meta block 存储（见 meta_block.h 的 MetaType），因此 ValueType
    //   只保留 data block per-key 排序所需的两个值，磁盘格式（tag 布局）不变。
    //   写路径（WAL/WriteBatch）的记录类型用独立的 RecordType（见 write_batch.h）。
    //
    //   0xFE 用作哨兵值 kMaxValueType（调试/边界检查），0xFF 保留不用（避免与
    //   kWalV2Flag=0x80 外层头标志位混淆——外层头在 WAL 中独立于 payload type）。
    enum class ValueType : uint8_t {
        kDeletion       = 0,    // 单 key 删除墓碑
        kValue          = 1,    // 正常值
        kMaxValueType   = 0xFE, // 哨兵值（调试/边界检查）
    };

    // 序列号上限（tag 高 56 位全 1）。B.3：SST 点查的「无快照」默认探测值；
    // 实际写入的 seq 恒小于此值，故以它构造的探测键排在该 user key 全部
    // 记录之前，Seek 落点即最新版本（与原 (max>>8)<<8 探测完全一致）。
    inline constexpr uint64_t kMaxSequenceNumber = (uint64_t{ 1 } << 56) - 1;

    // 功能: 把 64 位整数按大端写入 buf（8 字节）。
    // 原理: bswap + memcpy，避免逐字节移位；memcpy 消除对齐/别名问题。
    // 参数: buf 至少 8 字节可写。线程安全: 纯函数，可并发。
    inline void EncodeFixed64BE(char* buf, uint64_t v) noexcept {
        v = LSM_BSWAP64(v);
        std::memcpy(buf, &v, 8);
    }

    // 功能: 从 p 读 8 字节大端整数。参数: p 至少 8 字节可读。可并发调用。
    inline uint64_t DecodeFixed64BE(const char* p) noexcept {
        uint64_t v;
        std::memcpy(&v, p, 8);
        return LSM_BSWAP64(v);
    }

    // 功能: 打包内部键 = user_key + 8 字节大端 tag((seq << 8) | type)。
    // 原理: seq 占高 56 位、type 占低 8 位；配合 CompareInternal 实现
    //   「user_key 升序 + seq 降序」，同一用户键的最新版本天然排在最前。
    // 参数: seq 为全局单调递增序列号（低 56 位有效）；type 为记录类型。
    // 返回: 新分配的 string（一次 reserve，避免扩容）。
    // 线程安全: 纯函数，可并发。布局为磁盘格式，禁止改动（有逐字节回归守护）。
    inline std::string MakeInternalKey(const std::string& user_key,
        uint64_t seq, ValueType type) {
        std::string out;
        out.reserve(user_key.size() + 8);
        out.append(user_key);
        char buf[8];
        EncodeFixed64BE(buf, (seq << 8) | static_cast<uint8_t>(type));
        out.append(buf, 8);
        return out;
    }

    // ============================================================================
    // 用户键分片哈希（FNV-1a 32 位）
    //
    // MemTable 与 AppendOnlySimdTable 共用同一份实现，避免两处各自维护
    // 同名常量导致分片分布悄悄分叉。调用方自行按分片数取模（分片数是 2 的幂）。
    //
    // 功能: 对 user_key 计算 FNV-1a 32 位哈希（逐字节 xor 后乘素数）。
    // 参数: data/n 为键字节与长度。返回: 32 位哈希值。
    // 线程安全: 纯函数，可并发调用。
    // ============================================================================
    inline uint32_t HashUserKeyFNV1a(const char* data, size_t n) noexcept {
        uint32_t h = 2166136261u;
        for (size_t i = 0; i < n; ++i) {
            h ^= static_cast<unsigned char>(data[i]);
            h *= 16777619u;
        }
        return h;
    }

    // 功能: 零拷贝提取 user_key 部分（去掉尾部 8 字节 tag）。
    // 返回: 指向 ikey 内部的 Slice；ikey 长度 < 8（非法键）时返回空切片。
    // 线程安全: 纯函数，可并发；返回切片与 ikey 同生命周期。
    inline Slice UserKeyOf(const Slice& ikey) noexcept {
        if (ikey.size() < 8) return Slice{};
        return { ikey.data(), ikey.size() - 8 };
    }

    // 功能: 提取序列号 seq（tag 高 56 位）；非法键（<8 字节）返回 0。可并发。
    inline uint64_t SeqOf(const Slice& ikey) noexcept {
        if (ikey.size() < 8) return 0;
        return DecodeFixed64BE(ikey.data() + ikey.size() - 8) >> 8;
    }

    // 功能: 提取记录类型（tag 低 8 位）；非法键（<8 字节）保守返回 kDeletion。可并发。
    inline ValueType TypeOf(const Slice& ikey) noexcept {
        if (ikey.size() < 8) return ValueType::kDeletion;
        return static_cast<ValueType>(
            DecodeFixed64BE(ikey.data() + ikey.size() - 8) & 0xFF);
    }

    // ============================================================================
    // SIMD 加速的 user_key 比较（5.3）
    //
    // 功能: 按无符号字节序比较两个 user_key，返回 <0 / 0 / >0。
    // 原理: 全程直接比较 Slice，不做 ToString 拷贝（消除热路径堆分配）；
    //   公共长度 ≥ 16 字节时用 SSE2 一次比较 16 字节，movemask+ctz 定位
    //   第一个不同字节；< 16 字节走 memcmp（短 key 下 SSE 开销无收益）。
    //   前 16 字节相同则 memcmp 比较剩余，最后用长度决定大小（短者在前）。
    // 参数: ua/ub 为 user_key（不含 8 字节 tag）。
    // 线程安全: 纯函数、无共享状态，可并发调用。
    // ============================================================================
    inline int CompareUserKeys(const Slice& ua, const Slice& ub) noexcept {
        size_t n = ua.size() < ub.size() ? ua.size() : ub.size();
#if LSM_IK_HAS_SSE2
        if (n >= 16) {
            __m128i va = _mm_loadu_si128(
                reinterpret_cast<const __m128i*>(ua.data()));
            __m128i vb = _mm_loadu_si128(
                reinterpret_cast<const __m128i*>(ub.data()));
            uint32_t eq_mask = static_cast<uint32_t>(
                _mm_movemask_epi8(_mm_cmpeq_epi8(va, vb)));
            if (eq_mask != 0xFFFF) {
                int idx = LSM_CountTrailingZeros32((~eq_mask) & 0xFFFF);
                return static_cast<int>(static_cast<uint8_t>(ua.data()[idx]))
                    - static_cast<int>(static_cast<uint8_t>(ub.data()[idx]));
            }
            int r = std::memcmp(ua.data() + 16, ub.data() + 16, n - 16);
            if (r != 0) return r;
        }
        else
#endif
        {
            int r = std::memcmp(ua.data(), ub.data(), n);
            if (r != 0) return r;
        }
        if (ua.size() < ub.size()) return -1;
        if (ua.size() > ub.size()) return 1;
        return 0;
    }

    // ============================================================================
    // 内部键比较：user_key 升序 → seq 降序 → type 降序
    //
    // 功能: 全库统一排序规则（memtable / SST 块内二分 / compaction 归并共用）。
    // 原理: seq 降序使同一 user_key 的最新版本排最前，读路径取第一条命中即可；
    //   user_key 段走 SIMD 加速的 CompareUserKeys，零拷贝。
    // 注意: 任一键长度 < 8（非法内部键）时退化为整串字节序比较，保证不越界。
    // 线程安全: 纯函数，可并发调用。
    // ============================================================================
    inline int CompareInternal(const Slice& a, const Slice& b) noexcept {
        if (a.size() < 8 || b.size() < 8) {
            return a.compare(b);
        }
        Slice ua = UserKeyOf(a), ub = UserKeyOf(b);
        int r = CompareUserKeys(ua, ub);
        if (r != 0) return r;
        uint64_t sa = SeqOf(a), sb = SeqOf(b);
        if (sa != sb) return sa > sb ? -1 : 1;
        auto ta = TypeOf(a), tb = TypeOf(b);
        if (ta != tb) return ta > tb ? -1 : 1;
        return 0;
    }

} // namespace lsm