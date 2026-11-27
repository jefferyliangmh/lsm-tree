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
    // 线程安全: 只读，可并发；局部 prev_key/current_key 为调用栈私有。
    // 注意: 命中只保证 key >= target，调用方还须核对 user_key 是否相等。
    bool Block::Seek(const Slice& target, std::string* key, Slice* value) const {
        // 分支: 构造期已判定元数据非法的块直接拒绝。
        if (num_restarts_ == 0) return false;

        // ========================================================================
        // 第 1 步：restart 数组二分（在 restart 点上）
        //
        // 这里对 mid_key 调用 CompareInternal，会自动走 SIMD 加速的
        // CompareUserKeys 路径（key ≥ 16 字节时一次比较 16 字节）。
        // ========================================================================
        uint32_t left = 0, right = num_restarts_ - 1;
        // 循环: 上取整二分，收敛到「最后一个 restart key < target」的下标 left。
        // 终止条件: left==right。mid_key < target → 答案在 mid 及其右侧（left=mid，
        // 上取整保证不死循环）；否则答案在 mid 左侧（right=mid-1）。
        while (left < right) {
            uint32_t mid = (left + right + 1) / 2;
            uint32_t region_offset = 0;  // 第 mid 个重启点在块内的字节偏移
            std::memcpy(&region_offset,
                data_.data() + restarts_offset_ + mid * 4, 4);

            uint32_t s = 0, ns = 0, vl = 0, koff = 0, noff = 0;
            if (!DecodeEntry(region_offset, &s, &ns, &vl, &koff, &noff))
                return false;

            // 关键: 重启点 shared==0，后缀即完整 key，无需重建前缀即可比较。
            Slice mid_key(data_.data() + koff, ns);
            if (CompareInternal(mid_key, target) < 0) left = mid;
            else right = mid - 1;
        }

        // ========================================================================
        // 第 2 步：从 restart 起点线性扫描
        //
        // 优化点：
        //   - prev_key / current_key 都预留 capacity，避免每次迭代重新分配
        //   - resize + memcpy + append 比 assign + append 更快（复用已有 buffer）
        //   - swap(prev_key, current_key) 避免 std::string 拷贝
        //   - CompareInternal 内部走 SIMD 加速的 user_key 比较
        // ========================================================================
        uint32_t offset = 0;  // 定位到的重启点起始偏移，线性扫描游标
        std::memcpy(&offset, data_.data() + restarts_offset_ + left * 4, 4);

        // prev_key/current_key: 前缀重建的工作缓冲；预留 64B 覆盖常见 key 长度，
        // 栈上私有，无并发问题。
        std::string prev_key;
        std::string current_key;
        prev_key.reserve(64);
        current_key.reserve(64);

        // 循环: 从重启点起逐条重建完整 key（前缀 shared 字节取自 prev_key +
        // 本条后缀），直到首个 >= target 的条目。终止条件: 命中返回、
        // 解码失败返回，或游标越过 entry 区（该重启段内无 >= target 的 key，
        // 因二分已锁定段，扫完即整体未命中）。
        while (offset < restarts_offset_) {
            uint32_t s = 0, ns = 0, vl = 0, koff = 0, noff = 0;
            if (!DecodeEntry(offset, &s, &ns, &vl, &koff, &noff)) return false;

            // 复用 current_key 的 buffer（resize 不释放已有 capacity）
            current_key.resize(s);
            if (s > 0) std::memcpy(&current_key[0], prev_key.data(), s);
            current_key.append(data_.data() + koff, ns);

            // 分支: internal key 至少含 8 字节 seq/type tag，短于 8 即损坏。
            if (current_key.size() < 8) return false;

            Slice current_key_slice(current_key);
            // 分支: 首个 >= target 即 lower_bound 命中；key move 给调用方，
            // value 直接指向块内字节（零拷贝，Block 由 shared_ptr 保活）。
            if (CompareInternal(current_key_slice, target) >= 0) {
                *key = std::move(current_key);
                *value = Slice(data_.data() + koff + ns, vl);
                return true;
            }

            // swap 而非赋值：O(1) 交换缓冲，本条 key 成为下条的前缀来源。
            prev_key.swap(current_key);
            offset = noff;
        }
        return false;
    }

} // namespace lsm