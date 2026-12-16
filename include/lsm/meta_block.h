// lsm/meta_block.h — SST meta block: range tombstone 与 merge operand 的独立存储
//
// 设计原理:
//   ValueType 枚举（kDeletion=0, kValue=1）只管 data block 的 per-key 版本排序，
//   不扩展——保护 internal key tag 编码和 CompareInternal 排序规则。
//
//   range tombstone 和 merge operand 存储在 SST 的独立 meta block 中，
//   用独立的 MetaType 枚举标识，有各自的排序规则，与 data block 完全隔离。
//
// SST 布局（扩展后）:
//   [DataBlock 0..N-1] [Meta Block] [Bloom Block] [Index Block] [Footer 44B]
//                       ↑ 新增
//
// Footer 保留区 8B（原清零）:
//   [36..39] meta_off  (u32)   0=无 meta block（旧文件兼容）
//   [40..43] meta_size (u32)
//
// Meta Block 内部格式:
//   [u32 range_tombstone_count]
//   每条 range tombstone: u32 begin_len | begin_key | u32 end_len | end_key | u64 seq
//   按 begin_key 升序排列（支持二分查找区间覆盖）
//
//   [u32 merge_operand_count]
//   每条 merge operand: u32 key_len | user_key | u32 op_len | operand | u64 seq
//   按 user_key 升序 → seq 降序排列（支持连续遍历同 key 的 operand）

#pragma once

#include "lsm/slice.h"
#include "lsm/sequence_number.h"
#include <cstdint>
#include <string>
#include <vector>

namespace lsm {

    // MetaType: meta block 中的记录类型。独立于 ValueType，不参与 internal key 排序。
    enum class MetaType : uint8_t {
        kRangeTombstone = 1,   // range tombstone: [begin_key, end_key) 区间删除
        kMergeOperand   = 2,   // merge operand: per-key 的增量值
    };

    // Range tombstone: 删除 [begin_key, end_key) 区间内所有 key
    struct RangeTombstone {
        std::string begin_key;
        std::string end_key;   // 半开区间 [begin, end)
        uint64_t    seq;       // 写入时的序列号

        bool Covers(const Slice& key) const noexcept {
            return Slice(begin_key).compare(key) <= 0
                && Slice(end_key).compare(key) > 0;
        }
    };

    // Merge operand: 对 key 追加一个增量值
    struct MergeOperand {
        std::string user_key;
        std::string operand;
        uint64_t    seq;
    };

    // MetaBlockBuilder: 序列化 range tombstone 和 merge operand 到字节流
    class MetaBlockBuilder {
    public:
        // 添加 range tombstone（调用方须按 begin_key 升序添加）
        void AddRangeTombstone(const RangeTombstone& rt) {
            range_tombstones_.push_back(rt);
        }
        // 添加 merge operand（调用方须按 user_key 升序 → seq 严格降序添加；同 key 不可重复 seq）
        void AddMergeOperand(const MergeOperand& mo) {
            merge_operands_.push_back(mo);
        }

        bool Empty() const noexcept {
            return range_tombstones_.empty() && merge_operands_.empty();
        }

        // 序列化为字节流（写入 SST 文件）
        std::string Finish() const {
            std::string out;
            // Range tombstone 区
            EncodeU32(out, static_cast<uint32_t>(range_tombstones_.size()));
            for (const auto& rt : range_tombstones_) {
                EncodeString(out, rt.begin_key);
                EncodeString(out, rt.end_key);
                EncodeU64(out, rt.seq);
            }
            // Merge operand 区
            EncodeU32(out, static_cast<uint32_t>(merge_operands_.size()));
            for (const auto& mo : merge_operands_) {
                EncodeString(out, mo.user_key);
                EncodeString(out, mo.operand);
                EncodeU64(out, mo.seq);
            }
            return out;
        }

    private:
        static void EncodeU32(std::string& out, uint32_t v) {
            char buf[4];
            EncodeFixed32LE(buf, v);
            out.append(buf, 4);
        }
        static void EncodeU64(std::string& out, uint64_t v) {
            char buf[8];
            EncodeFixed64LE(buf, v);
            out.append(buf, 8);
        }
        static void EncodeString(std::string& out, const std::string& s) {
            EncodeU32(out, static_cast<uint32_t>(s.size()));
            out.append(s);
        }
        // 小端编码（与 SST 其他部分一致：CRC 用小端，index offset 用小端）
        static void EncodeFixed32LE(char* buf, uint32_t v) {
            buf[0] = static_cast<char>(v & 0xFF);
            buf[1] = static_cast<char>((v >> 8) & 0xFF);
            buf[2] = static_cast<char>((v >> 16) & 0xFF);
            buf[3] = static_cast<char>((v >> 24) & 0xFF);
        }
        static void EncodeFixed64LE(char* buf, uint64_t v) {
            for (int i = 0; i < 8; ++i)
                buf[i] = static_cast<char>((v >> (8 * i)) & 0xFF);
        }

        std::vector<RangeTombstone> range_tombstones_;
        std::vector<MergeOperand>   merge_operands_;
    };

    // MetaBlockReader: 从字节流反序列化 range tombstone 和 merge operand
    class MetaBlockReader {
    public:
        explicit MetaBlockReader(const Slice& data) : data_(data) {
            valid_ = Parse();
        }

        bool Valid() const noexcept { return valid_; }

        const std::vector<RangeTombstone>& RangeTombstones() const noexcept {
            return range_tombstones_;
        }
        const std::vector<MergeOperand>& MergeOperands() const noexcept {
            return merge_operands_;
        }

        // 返回覆盖 key 的最大 seq <= snap_seq 的 range tombstone 序列号（0 = 无覆盖）。
        // range_tombstones_ 按 begin_key 升序，二分查找最后一个 begin_key <= key。
        uint64_t IsCoveredByRangeTombstone(const Slice& key, uint64_t snap_seq) const {
            if (range_tombstones_.empty()) return 0;
            // 二分找最后一个 begin_key <= key
            size_t lo = 0, hi = range_tombstones_.size();
            while (lo < hi) {
                size_t mid = lo + (hi - lo) / 2;
                if (Slice(range_tombstones_[mid].begin_key).compare(key) <= 0)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            if (lo == 0) return 0;
            // 从 lo-1 向前检查（可能有多个 begin_key <= key 的 tombstone），取最大 seq。
            uint64_t max_seq = 0;
            for (size_t i = lo; i > 0; --i) {
                const size_t index = i - 1;
                // Every earlier tombstone has begin_key <= key. If the maximum
                // end key in this prefix is <= key, no earlier interval can
                // cover key, so the backward scan can stop safely.
                const size_t max_end_index = prefix_max_end_indices_[index];
                if (Slice(range_tombstones_[max_end_index].end_key).compare(key) <= 0)
                    break;
                const auto& rt = range_tombstones_[index];
                if (rt.seq > snap_seq) continue;
                if (rt.Covers(key) && rt.seq > max_seq) max_seq = rt.seq;
            }
            return max_seq;
        }

        // 收集 user_key 的所有 min_seq < seq <= snap_seq 的 merge operand。
        // min_seq = base/deletion 序列号：只收集晚于 base/删除的 operand
        // （早于 base/删除的 operand 已被覆盖，不参与合并）。
        // 返回 true 表示有 operand（out 已填充），false 表示无。
        bool CollectMergeOperands(const Slice& user_key, uint64_t snap_seq,
            uint64_t min_seq, std::vector<MergeOperand>* out) const {
            if (merge_operands_.empty()) return false;
            // 二分找第一个 user_key >= key 的位置
            size_t lo = 0, hi = merge_operands_.size();
            while (lo < hi) {
                size_t mid = lo + (hi - lo) / 2;
                if (Slice(merge_operands_[mid].user_key).compare(user_key) < 0)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            bool found = false;
            for (size_t i = lo; i < merge_operands_.size(); ++i) {
                const auto& mo = merge_operands_[i];
                if (Slice(mo.user_key).compare(user_key) != 0) break;
                if (mo.seq > snap_seq || mo.seq <= min_seq) continue;
                out->push_back(mo);
                found = true;
            }
            return found;
        }

    private:
        bool Parse() {
            const char* p = data_.data();
            const char* end = p + data_.size();
            // Range tombstone 区
            if (end - p < 4) return false;
            uint32_t rt_count = DecodeU32(p);
            for (uint32_t i = 0; i < rt_count; ++i) {
                RangeTombstone rt;
                if (!DecodeString(p, end, rt.begin_key)) return false;
                if (!DecodeString(p, end, rt.end_key)) return false;
                if (!DecodeU64(p, end, rt.seq)) return false;
                if (rt.seq == 0 || rt.seq > kMaxAssignableSequenceNumber)
                    return false;
                // Lookup uses binary search by begin_key and relies on valid
                // half-open intervals. Reject malformed ordering instead of
                // silently returning incomplete coverage results.
                if (Slice(rt.begin_key).compare(Slice(rt.end_key)) >= 0)
                    return false;
                if (!range_tombstones_.empty() &&
                    Slice(range_tombstones_.back().begin_key).compare(
                        Slice(rt.begin_key)) > 0)
                    return false;
                size_t prefix_max_end_index = i == 0
                    ? 0 : prefix_max_end_indices_.back();
                if (i == 0 ||
                    Slice(range_tombstones_[prefix_max_end_index].end_key).compare(
                        Slice(rt.end_key)) < 0)
                    prefix_max_end_index = i;
                range_tombstones_.push_back(std::move(rt));
                prefix_max_end_indices_.push_back(prefix_max_end_index);
            }
            // Merge operand 区
            if (end - p < 4) return false;
            uint32_t mo_count = DecodeU32(p);
            for (uint32_t i = 0; i < mo_count; ++i) {
                MergeOperand mo;
                if (!DecodeString(p, end, mo.user_key)) return false;
                if (!DecodeString(p, end, mo.operand)) return false;
                if (!DecodeU64(p, end, mo.seq)) return false;
                if (mo.seq == 0 || mo.seq > kMaxAssignableSequenceNumber)
                    return false;
                // CollectMergeOperands binary-searches user_key and expects
                // strictly descending sequence order within each key. A global
                // write sequence identifies one operation, so equal sequences
                // would duplicate a merge operand and must be rejected.
                if (!merge_operands_.empty()) {
                    const auto& previous = merge_operands_.back();
                    const int key_order = Slice(previous.user_key).compare(
                        Slice(mo.user_key));
                    if (key_order > 0 ||
                        (key_order == 0 && previous.seq <= mo.seq))
                        return false;
                }
                merge_operands_.push_back(std::move(mo));
            }
            return p == end;
        }

        static uint32_t DecodeU32(const char*& p) {
            uint32_t v = static_cast<uint8_t>(p[0])
                | (static_cast<uint8_t>(p[1]) << 8)
                | (static_cast<uint8_t>(p[2]) << 16)
                | (static_cast<uint32_t>(static_cast<uint8_t>(p[3])) << 24);
            p += 4;
            return v;
        }
        static bool DecodeU64(const char*& p, const char* end, uint64_t& out) {
            if (end - p < 8) return false;
            uint64_t v = 0;
            for (int i = 0; i < 8; ++i)
                v |= static_cast<uint64_t>(static_cast<uint8_t>(p[i])) << (8 * i);
            p += 8;
            out = v;
            return true;
        }
        static bool DecodeString(const char*& p, const char* end, std::string& out) {
            if (end - p < 4) return false;
            uint32_t len = DecodeU32(p);
            if (end - p < static_cast<ptrdiff_t>(len)) return false;
            out.assign(p, len);
            p += len;
            return true;
        }

        Slice data_;
        bool valid_ = false;
        std::vector<RangeTombstone> range_tombstones_;
        // Index of the maximum end key in each prefix; avoids per-entry string copies.
        std::vector<size_t> prefix_max_end_indices_;
        std::vector<MergeOperand>   merge_operands_;
    };

} // namespace lsm
