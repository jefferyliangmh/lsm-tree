// ============================================================================
// 文件: src/block.cpp
// 模块: SST 数据块（Block）编解码
// 职责: 实现 LevelDB 兼容的数据块格式——前缀压缩构建（BlockBuilder）、
//       重启点二分 + 线性扫描的块内点查（Block），以及 varint32 编解码。
//
// 设计要点:
//   - 块磁盘格式（磁盘格式，禁止改动，test_p1 逐字节守护）：
//     [entry 0..N-1][restart_0..restart_R-1 各 u32 小端][num_restarts u32]
//     entry = varint32 shared | varint32 non_shared | varint32 value_len
//             | non_shared_key 后缀 | value
//   - 前缀压缩：相邻 key 只存与上一条不同的后缀，shared 字节复用前缀；
//     每 block_restart_interval（默认 16）条设一个 restart point（shared=0），
//     使块内可二分定位后再小范围线性扫，兼顾压缩率与查找速度。
//   - Block::Seek 两步：先在 restart 数组上二分找最后一个 key < target 的
//     重启点，再从该点线性重建完整 key，直到首个 >= target 的条目。
// 性能相关: 块是读路径最小 I/O 与缓存单位；前缀压缩降低块体积（控读放大），
//   重启点二分把块内查找从 O(n) 降到 O(log R + restart_interval)。
// 注意事项: 块内 key 是 internal key（user_key + 8 字节 seq/type tag），
//   比较必须走 CompareInternal（user_key 升序、seq 降序）；DecodeEntry 返回
//   false 时所有输出参数未写，调用者必须提前返回，不得继续使用。
// ============================================================================
#include "lsm/block.h"

#include <cstring>
#include <limits>
#include "lsm/internal_key.h"

namespace lsm {

    // ============================================================================
    // varint32（LevelDB 变长整数编码，磁盘格式，禁止改动，test_p1 逐字节守护）
    // ============================================================================

    // 功能: 把 uint32 按 varint32 追加到 dst 尾部（每字节低 7 位存数据，
    //       最高位 1 表示后续还有字节；小值只占 1 字节，节省块空间）。
    // 参数: dst 目标缓冲；value 待编码值。返回: 无。
    // 线程安全: 无共享状态，dst 由调用者独占。
    void PutVarint32(std::string* dst, uint32_t value) {
        // 循环: 每次输出低 7 位并置续位 0x80，右移 7 位；value < 0x80 时退出。
        while (value >= 0x80) {
            dst->push_back(static_cast<char>(value | 0x80));
            value >>= 7;
        }
        dst->push_back(static_cast<char>(value));
    }

    // 功能: 从 input 头部解码一个 varint32，成功后消费掉对应字节。
    // 参数: input 剩余字节视图（就地前移）；value 输出解码值。
    // 返回: true 成功；false 表示截断/超长（最多 5 字节），此时 *value 未写。
    // 线程安全: 无共享状态。注意: 损坏数据在此被拦截，调用者必须检查返回值。
    bool GetVarint32(std::string_view* input, uint32_t* value) {
        uint32_t result = 0;
        // 循环: 每轮取 1 字节，低 7 位按 shift 拼入结果；最高位为 0 即结束。
        // 终止条件: shift>28（uint32 最多 5 字节）或输入耗尽，防御损坏编码。
        for (int shift = 0; shift <= 28 && !input->empty(); shift += 7) {
            uint8_t byte = static_cast<uint8_t>((*input)[0]);
            input->remove_prefix(1);
            result |= static_cast<uint32_t>(byte & 0x7F) << shift;
            if ((byte & 0x80) == 0) {
                *value = result;
                return true;
            }
        }
        return false;
    }

    // ============================================================================
    // BlockBuilder
    // ============================================================================

    // 功能: 向块内追加一条 key/value（key 必须按块内序严格递增，调用方保证）。
    // 原理: 前缀压缩——只存与上一条 key 的公共前缀长度 shared 和差异后缀，
    //   相邻 key（尤其 internal key 共享 user_key 前缀）压缩率高，块更小、
    //   读放大更低；每 restart_interval 条强制 shared=0 建立重启点，
    //   使 Seek 能二分跳转而不必从头解码。
    // 参数: key 完整 internal key；value 值或删除标记的载荷。返回: 无。
    // 线程安全: 仅构建线程单线程使用（TableBuilder 内部）。
    // 注意: 本函数不做大小检查，是否落盘由 TableBuilder 按 block_size 决定。
    void BlockBuilder::Add(const Slice& key, const Slice& value) {
        size_t shared = 0;  // 与上一条 key 的公共前缀字节数
        if (counter_ < restart_interval_) {
            // 非重启点：逐字节求最长公共前缀（上界为两 key 的较短长度）。
            size_t min_len = std::min(last_key_.size(), key.size());
            while (shared < min_len && last_key_[shared] == key[shared]) ++shared;
        }
        else {
            // 到达重启间隔：本条作为 restart point，shared 保持 0（存完整 key）。
            AddRestartPoint();
        }

        size_t non_shared = key.size() - shared;
        PutVarint32(&buffer_, static_cast<uint32_t>(shared));
        PutVarint32(&buffer_, static_cast<uint32_t>(non_shared));
        PutVarint32(&buffer_, static_cast<uint32_t>(value.size()));
        buffer_.append(key.data() + shared, non_shared);
        buffer_.append(value.data(), value.size());

        last_key_.assign(key.data(), key.size());
        ++counter_;
    }

    // 功能: 记录一个重启点：当前缓冲末尾即下一条 entry 的起始偏移，
    //       并把间隔计数清零。仅 Add 内部在到达 restart_interval 时调用。
    void BlockBuilder::AddRestartPoint() {
        restarts_.push_back(static_cast<uint32_t>(buffer_.size()));
        counter_ = 0;
    }

    // 功能: 结束构建，把重启点数组（各 u32 小端）与 num_restarts（u32）追加到
    //       块尾，返回完整块字节视图（磁盘格式，禁止改动，test_p1 逐字节守护）。
    // 返回: 指向内部 buffer_ 的 Slice，在下次 Reset/Add 前有效。
    // 线程安全: 仅构建线程单线程使用。注意: Finish 后不应再 Add。
    Slice BlockBuilder::Finish() {
        // 循环: 依序落盘每个重启点偏移；读端靠尾部 num_restarts 反推数组位置。
        for (uint32_t r : restarts_) {
            buffer_.append(reinterpret_cast<const char*>(&r), 4);
        }
        uint32_t num = static_cast<uint32_t>(restarts_.size());
        buffer_.append(reinterpret_cast<const char*>(&num), 4);
        finished_ = true;
        return Slice(buffer_);
    }

    // 功能: 估算 Finish 后的块字节数 = 已写 entry + 重启点数组(R*4) + 尾部计数(4)。
    //       TableBuilder 用它与 block_size 比较决定是否切块（不含 5B trailer）。
    size_t BlockBuilder::CurrentSizeEstimate() const {
        return buffer_.size() + restarts_.size() * 4 + 4;
    }

    // 功能: 清空全部状态以复用构建器（下一个数据块）；重启点数组重置为 {0}，
    //       即新块首条 entry 必为重启点。仅构建线程单线程调用。
    void BlockBuilder::Reset() {
        buffer_.clear();
        restarts_.clear();
        restarts_.push_back(0);
        counter_ = 0;
        last_key_.clear();
        finished_ = false;
    }

    // ============================================================================
    // Block
    // ============================================================================

    // 功能: 接管完整块字节（不含 5B trailer），解析尾部重启点元数据。
    // 原理: 块尾最后 4 字节是 num_restarts，往前 num_restarts*4 字节是重启点
    //   偏移数组；据此算出 restarts_offset_（entry 区与重启点区的分界）。
    //   构造只做 O(1) 元数据解析，不逐条解码——预取/缓存路径构造代价低。
    // 参数: data 块内容（move 接管所有权）。
    // 线程安全: 构造完成后 Block 只读，可被多线程共享（缓存返回 shared_ptr）。
    // 注意: 非法元数据（过小/计数越界）置 num_restarts_=0，Seek 直接返回 false，
    //   把损坏拦截在解析层而不是越界读。
    Block::Block(std::string data) : data_(std::move(data)) {
        // 分支: 连尾部计数都放不下 → 视为空/坏块。
        if (data_.size() < 4) {
            num_restarts_ = 0;
            return;
        }
        std::memcpy(&num_restarts_, data_.data() + data_.size() - 4, 4);
        // 分支: 计数为 0 或数组体积超过剩余空间 → 损坏，标记不可用。
        if (num_restarts_ == 0 ||
            num_restarts_ > (data_.size() - 4) / 4) {
            num_restarts_ = 0;
            return;
        }
        restarts_offset_ = static_cast<uint32_t>(
            data_.size() - 4 - num_restarts_ * 4);
    }

    // Expensive verifier used by TableReader::ValidateFullIntegrity(). The normal
    // read path keeps Block construction O(1); this scan proves the restart array
    // points to real entry boundaries and that all prefix-compressed keys are ordered.
    bool Block::ValidateStructure(std::string* first_key_out,
        std::string* last_key_out, uint64_t* max_sequence_out,
        EntryValidator entry_validator, void* validator_context) const {
        if (num_restarts_ == 0 ||
            static_cast<uint64_t>(restarts_offset_) +
                static_cast<uint64_t>(num_restarts_) * 4 + 4 != data_.size())
            return false;

        uint32_t previous_restart = 0;
        for (uint32_t i = 0; i < num_restarts_; ++i) {
            uint32_t restart = 0;
            std::memcpy(&restart, data_.data() + restarts_offset_ +
                static_cast<size_t>(i) * 4, sizeof(restart));
            if (restart >= restarts_offset_ ||
                (i == 0 ? restart != 0 : restart <= previous_restart))
                return false;
            previous_restart = restart;
        }

        uint32_t offset = 0;
        uint32_t restart_index = 0;
        std::string previous_key;
        std::string first_key;
        uint64_t max_sequence = 0;
        while (offset < restarts_offset_) {
            bool is_restart = false;
            if (restart_index < num_restarts_) {
                uint32_t restart = 0;
                std::memcpy(&restart, data_.data() + restarts_offset_ +
                    static_cast<size_t>(restart_index) * 4, sizeof(restart));
                if (restart < offset) return false;
                is_restart = restart == offset;
            }

            uint32_t shared = 0, non_shared = 0, value_len = 0;
            uint32_t key_offset = 0, next_offset = 0;
            if (!DecodeEntry(offset, &shared, &non_shared, &value_len,
                &key_offset, &next_offset))
                return false;
            if ((is_restart && shared != 0) || shared > previous_key.size())
                return false;

            std::string current_key(previous_key.data(), shared);
            current_key.append(data_.data() + key_offset, non_shared);
            const Slice key(current_key.data(), current_key.size());
            if (key.size() < 8) return false;
            const uint64_t sequence = SeqOf(key);
            if (sequence == 0 || sequence > kMaxAssignableSequenceNumber)
                return false;
            if (sequence > max_sequence) max_sequence = sequence;
            const ValueType type = TypeOf(key);
            if (type != ValueType::kDeletion && type != ValueType::kValue)
                return false;
            if (!previous_key.empty() &&
                CompareInternal(Slice(previous_key), key) >= 0)
                return false;
            if (entry_validator && !entry_validator(key, validator_context))
                return false;
            if (previous_key.empty()) first_key = current_key;

            previous_key.swap(current_key);
            offset = next_offset;
            if (is_restart) ++restart_index;
        }
        if (offset != restarts_offset_ || restart_index != num_restarts_)
            return false;
        if (first_key_out) *first_key_out = std::move(first_key);
        if (last_key_out) *last_key_out = std::move(previous_key);
        if (max_sequence_out) *max_sequence_out = max_sequence;
        return true;
    }

    // 功能: 解码 offset 处 entry 的三个 varint 头（shared/non_shared/value_len），
    //       并算出 key 后缀起始位置与下一条 entry 偏移，全程带边界校验。
    // 参数: offset 块内字节偏移；输出 shared 前缀复用长度、non_shared 后缀长、
    //       value_len 值长（字节）、key_offset 后缀起点、next_offset 下一条起点。
    // 返回: true 成功；false 表示越界/截断/varint 损坏。
    // 线程安全: 只读 data_，可并发调用。
    // ★ 关键改动：一次解析返回所有需要的信息，消除重复解析
    //   返回 false 时所有输出参数都不写，调用者必须在 false 时提前返回
    bool Block::DecodeEntry(uint32_t offset, uint32_t* shared,
        uint32_t* non_shared, uint32_t* value_len,
        uint32_t* key_offset, uint32_t* next_offset) const {
        // 分支: offset 已进入重启点区（或越界）→ 不是合法 entry 起点。
        if (offset >= restarts_offset_) return false;

        std::string_view input(data_.data() + offset, restarts_offset_ - offset);

        uint32_t s = 0, ns = 0, vl = 0;  // 三个 varint 头的暂存值
        if (!GetVarint32(&input, &s))  return false;
        if (!GetVarint32(&input, &ns)) return false;
        if (!GetVarint32(&input, &vl)) return false;

        // header 长度 = 三个 varint 的总字节数
        size_t header_len = static_cast<size_t>(
            input.data() - (data_.data() + offset));

        // 计算 entry 结束位置，检查边界
        // 关键: 用 uint64 相加防 uint32 回绕，损坏长度在此被拦截而非越界读。
        uint64_t end = static_cast<uint64_t>(offset) + header_len + ns + vl;
        if (end > restarts_offset_) return false;

        *shared = s;
        *non_shared = ns;
        *value_len = vl;
        *key_offset = offset + static_cast<uint32_t>(header_len);
        *next_offset = static_cast<uint32_t>(end);
        return true;
    }

    // 功能: 块内点查——找第一个 internal key >= target 的 entry（lower_bound）。
    // 原理: 两步定位。重启点上的 key 是完整存储且有序的，先在 restart 数组上
    //   二分（O(log R)）锁定「最后一个 key < target」的重启点，再从该点起
    //   最多线性扫 restart_interval 条重建完整 key。相比全块线性扫，
    //   把块内查找降到 O(log R + interval)，是点查热点路径。
    // 参数: target 目标 internal key（Get 用最大 seq 构造探针）；
    //       key 输出完整 internal key（调用者提供存储，move 交付）；
    //       value 输出值视图，指向块内 data_，Block 存活期间有效。
    // 返回: true 命中；false 未命中或块损坏（输出参数未写）。
    // 线程安全: Block 只读可并发；每次调用的 SeekScratch 必须由调用者独占。
    // 注意: 命中只保证 key >= target，调用方还须核对 user_key 是否相等。
    bool Block::Seek(const Slice& target, SeekScratch* scratch,
        Slice* key, Slice* value) const {
        if (!scratch || !key || !value || num_restarts_ == 0) return false;

        // 第 1 步：restart 数组二分。restart key 的 shared_len 必为 0，
        // 因此可以直接用块内 Slice 比较，无需重建完整 key。
        uint32_t left = 0, right = num_restarts_ - 1;
        while (left < right) {
            uint32_t mid = (left + right + 1) / 2;
            uint32_t region_offset = 0;
            std::memcpy(&region_offset,
                data_.data() + restarts_offset_ + mid * 4, 4);

            uint32_t s = 0, ns = 0, vl = 0, koff = 0, noff = 0;
            if (!DecodeEntry(region_offset, &s, &ns, &vl, &koff, &noff) || s != 0)
                return false;
            Slice mid_key(data_.data() + koff, ns);
            if (CompareInternal(mid_key, target) < 0) left = mid;
            else right = mid - 1;
        }

        uint32_t offset = 0;
        std::memcpy(&offset, data_.data() + restarts_offset_ + left * 4, 4);

        // 两个槽位交替保存前一条与当前条 internal key。常见 key 完全落在
        // inline_keys，不触发堆分配；超长 key 才使用对应 overflow string。
        constexpr std::size_t kInline = SeekScratch::kInlineKeyBytes;
        std::size_t prev_size = 0;
        unsigned prev_slot = 0;
        unsigned current_slot = 1;

        while (offset < restarts_offset_) {
            uint32_t shared = 0, non_shared = 0, value_len = 0;
            uint32_t key_offset = 0, next_offset = 0;
            if (!DecodeEntry(offset, &shared, &non_shared, &value_len,
                &key_offset, &next_offset))
                return false;
            if (shared > prev_size ||
                static_cast<std::size_t>(non_shared) >
                    (std::numeric_limits<std::size_t>::max)() - shared)
                return false;

            const std::size_t current_size = static_cast<std::size_t>(shared) + non_shared;
            char* current_data = nullptr;
            if (current_size <= kInline) {
                current_data = scratch->inline_keys[current_slot].data();
            } else {
                auto& overflow = scratch->overflow_keys[current_slot];
                overflow.resize(current_size);
                current_data = overflow.data();
            }

            if (shared > 0) {
                const char* prev_data = prev_size <= kInline
                    ? scratch->inline_keys[prev_slot].data()
                    : scratch->overflow_keys[prev_slot].data();
                std::memcpy(current_data, prev_data, shared);
            }
            if (non_shared > 0)
                std::memcpy(current_data + shared, data_.data() + key_offset, non_shared);

            if (current_size < 8) return false;
            Slice current_key(current_data, current_size);
            if (CompareInternal(current_key, target) >= 0) {
                *key = current_key;
                *value = Slice(data_.data() + key_offset + non_shared, value_len);
                return true;
            }

            prev_size = current_size;
            prev_slot = current_slot;
            current_slot = 1u - current_slot;
            offset = next_offset;
        }
        return false;
    }

    // 兼容原有 string 输出接口；SST 点查直接使用上面的 caller-owned scratch
    // 重载，避免为重建 key 的两个临时工作缓冲和结果 key 分配堆内存。
    bool Block::Seek(const Slice& target, std::string* key, Slice* value) const {
        if (!key || !value) return false;
        SeekScratch scratch;
        Slice found_key;
        if (!Seek(target, &scratch, &found_key, value)) return false;
        key->assign(found_key.data(), found_key.size());
        return true;
    }

} // namespace lsm