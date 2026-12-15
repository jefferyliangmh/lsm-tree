// ============================================================================
// 文件: include/lsm/block.h
// 模块: SST 数据块（构建 / 解析 / 块内查找）
// 职责: 定义 BlockHandle 与 LevelDB 兼容的前缀压缩块格式；BlockBuilder 顺序
//   构建块，Block 解析块并提供 restart 二分 + 线性扫描的 Seek。
//
// 设计要点:
//   - 前缀压缩: 每条 entry 只存与上一条 key 的非共享后缀，节省块体积；
//     每 restart_interval 条设一个 restart point（shared_len=0），支持二分。
//   - DecodeEntry 一次解析返回全部字段（shared/non_shared/value_len/偏移），
//     消除 Seek 热路径上的重复 varint 解析。
//   - Seek 的键比较走 CompareInternal（SIMD 加速），键重建复用 string 缓冲。
// 性能相关: 块是读路径最小 I/O 与缓存单元；块内查找效率直接决定点查延迟。
// 注意事项: 块布局与 varint32 编码是磁盘格式，禁止改动（有逐字节回归守护）。
//   Block 构造后不可变，可多线程并发只读；生命周期由 block cache 的
//   shared_ptr 管理，使用期间必须持有句柄防止驱逐。
// ============================================================================
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>
#include "lsm/slice.h"

namespace lsm {

// ============================================================================
// BlockHandle：指向 SSTable 中一个块的 (offset, size)
// 对标 LevelDB 的 BlockHandle / RocksDB 的 BlockHandle。
// ============================================================================
struct BlockHandle {
    uint64_t offset = 0;   // 块体在 SST 文件内的起始偏移（字节）
    uint64_t size   = 0;   // 块体字节数（不含 5 字节 trailer）
};

// ============================================================================
// BlockBuilder：构建一个数据块
//
// 块格式（LevelDB 兼容）：
//   [entry 0][entry 1]...[entry N-1][restart_0]...[restart_R-1][num_restarts u32]
//   每条 entry：
//     varint32 shared_len | varint32 non_shared_len | varint32 value_len
//     | non_shared_key | value
//   每 block_restart_interval 条记录建立一个 restart point（shared_len=0）
//
// restart point 让块内可以二分查找，而不是线性扫描。
// ============================================================================
// 线程安全: 非线程安全，构建期间仅由单个 flush/compaction 线程独占使用。
class BlockBuilder {
public:
    // 参数: restart_interval = 每隔多少条记录设一个 restart point（条数，
    //   默认 16，来自 Options::block_restart_interval）；越小二分越快、体积越大。
    explicit BlockBuilder(size_t restart_interval = 16)
        : restart_interval_(restart_interval) {
        restarts_.push_back(0);   // 第一个 restart 在 offset 0
    }

    // 功能: 追加一条 (key, value)。key 必须按内部键序非递减传入。
    // 原理: 与 last_key_ 求公共前缀，只写非共享后缀（前缀压缩）；
    //   计满 restart_interval 条则先落一个 restart point（该条 shared_len=0）。
    // 线程安全: 仅构建线程调用。
    void Add(const Slice& key, const Slice& value);
    // 功能: 追加 restart 偏移数组与 num_restarts(u32) 收尾，返回整块字节视图。
    // 返回: 指向内部 buffer_ 的 Slice；下次 Add/Reset 前有效。
    Slice Finish();
    // 功能: 估算成品块大小 = 已写字节 + restart 数组 + num_restarts（字节），
    //   供 TableBuilder 判断是否达到 block_size 触发落盘。
    size_t CurrentSizeEstimate() const;
    // 功能: 清空全部状态复用本对象（含重建 offset 0 的首个 restart）。
    void Reset();
    bool Empty() const { return buffer_.empty(); }   // 是否尚未写入任何 entry

private:
    // 功能: 把当前 buffer_ 末尾登记为新的 restart point，并把计数器清零。
    void AddRestartPoint();

    std::string buffer_;               // 块体字节缓冲（entry 序列，构建期可变）
    std::vector<uint32_t> restarts_;   // 各 restart point 在块内的偏移（字节）
    size_t restart_interval_;          // restart 间隔（条数），构造后不变
    size_t counter_ = 0;        // 自上次 restart 以来的 entry 数
    std::string last_key_;             // 上一条完整 key，用于计算共享前缀
    bool finished_ = false;            // 是否已调用 Finish（仅状态标记）
};

// ============================================================================
// Block：解析一个已完成的数据块，提供块内二分查找
//
// 生命周期由 BlockCache 的引用计数管理；调用者拿到 Block* 后
// 必须保证在使用期间 BlockCache 不会驱逐它（通过 Ref/Unref）。
// ============================================================================
// 线程安全: 构造后完全不可变，可被多线程并发 Seek（缓存共享的基础）。
class Block {
public:
    // 功能: 接管完整块内容并解析尾部 restart 数组。
    // 参数: data 必须是完整的块内容（不含 5 字节 trailer）。
    // 注意: 尾部 num_restarts 非法（0 或越界）时置 num_restarts_=0，
    //   后续 Seek 直接返回 false，不会越界读。
    explicit Block(std::string data);

    // SST 点查使用的 caller-owned 工作区。两个 key 槽位轮换，常见 internal
    // key 直接写入 inline 数组；超长 key 使用 overflow string。
    struct SeekScratch {
        static constexpr std::size_t kInlineKeyBytes = 256;
        std::array<std::array<char, kInlineKeyBytes>, 2> inline_keys;
        std::array<std::string, 2> overflow_keys{};
    };

    // 功能: 在块内查找第一个内部键 >= target 的 entry（target 为完整内部键）。
    // 原理: restart 数组二分后线性扫描；caller-owned SeekScratch 的两个 inline
    //   槽位交替重建前缀压缩 key，超过 inline 容量才使用 overflow string。
    // 参数/返回: scratch 重用期间，*key 指向 scratch 中的完整内部键；
    //   *value 指向块内数据（data_ 存活期间有效），返回 true；未命中返回 false。
    // 线程安全: scratch 由调用者独占；Block 本身 const 只读，可并发调用。
    bool Seek(const Slice& target, SeekScratch* scratch,
        Slice* key, Slice* value) const;
    bool Seek(const Slice& target, std::string* key, Slice* value) const;

    // restart point 个数（≈ 条目数 / restart_interval，粗略规模指标，用于诊断）
    size_t NumRestarts() const { return num_restarts_; }
    size_t size() const { return data_.size(); }   // 块体字节数（不含 trailer）
    // Slow structural verifier for diagnostics: validate restart offsets, every
    // entry boundary/prefix, internal-key domain, and strict in-block key order.
    using EntryValidator = bool (*)(const Slice& internal_key, void* context);
    bool ValidateStructure(std::string* first_key = nullptr,
            std::string* last_key = nullptr,
            uint64_t* max_sequence = nullptr,
            EntryValidator entry_validator = nullptr,
            void* validator_context = nullptr) const;
    // C.5: 返回块体字节只读指针（供迭代器路径从 Block 提取块体复用解析逻辑）。
    //   data_ 存活期间有效（Block 生命周期内）。
    const char* data_ptr() const { return data_.data(); }

private:
    // 功能: 一次解析 offset 处 entry 的三个 varint 头，返回所有需要的信息
    //   （共享前缀长/非共享长/值长/key 起始偏移/下一条偏移），消除重复解析。
    // 返回 false 时输出参数不写；调用者必须在 false 时提前返回。
    // 注意: 越界（offset 或 entry 末尾超出 restarts_offset_）一律返回 false。
    bool DecodeEntry(uint32_t offset, uint32_t* shared,
        uint32_t* non_shared, uint32_t* value_len,
        uint32_t* key_offset, uint32_t* next_offset) const;

    std::string data_;                  // 完整块字节（含 restart 数组），构造后不可变
    uint32_t restarts_offset_ = 0;      // restart 数组在块内的起始偏移（字节）
    uint32_t num_restarts_ = 0;         // restart point 个数；0 表示块非法/为空
};

// ============================================================================
// 变长整数编解码（LevelDB varint32）
// 每字节低 7 位存数据、最高位为续位标志；小整数只占 1 字节。
// 编码为磁盘格式，禁止改动（有逐字节回归守护）。
// ============================================================================
// 功能: 把 value 按 varint32 追加到 *dst 末尾（1~5 字节）。可并发（各写各的 dst）。
void PutVarint32(std::string* dst, uint32_t value);
// 功能: 从 *input 头部解码一个 varint32，成功则前移 input 并写 *value。
// 返回: false 表示字节流截断或超过 5 字节（损坏数据），*value 不写。
bool GetVarint32(std::string_view* input, uint32_t* value);

} // namespace lsm