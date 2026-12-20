#pragma once
// ============================================================================
// 文件: include/lsm/db_iterator.h
// 模块: DB 级归并迭代器（计划 C.6）
// 职责: 在 SuperVersion 读视图内把 memtable / immutable / 各层 SST 的有序
//   迭代器做 k 路归并，对外提供全库 user key 升序的范围扫描；支持快照读
//   （只看 seq <= 快照值 的最新可见版本）与 Seek/前缀遍历。
//
// 设计要点:
//   - 源优先级（新→旧）: mutable memtable → immutable（新→旧）→ L0（文件号
//     降序）→ L1+（层浅→深）。同 user key 多源出现时取优先级最高源的
//     「seq <= 快照值」最新版本；墓碑遮蔽更旧值（对外不可见）。
//   - 生命周期: 持有 SuperVersion 引用（Ref/Unref），迭代期间 flush/compaction
//     不阻塞、视图不回收；SST reader 由 Version shared_ptr 保活。
//   - 快照: 构造时固定 seq（调用方传入或取连续完成水位）；迭代期间写入不
//     影响可见性（seq 过滤）。memtable 迭代器本身可见新插入节点，但新节点
//     seq > 快照值被过滤，语义一致。
//   - Seek(target): 各源线性推进到 user key >= target（SST 源经索引二分可
//     优化，首版统一线性推进保证正确；跳表/flat 源天然有序）。
// 线程安全: 单迭代器仅一个线程使用；不同迭代器可并发。
// ============================================================================
#include <cstring>
#include <memory>
#include <string>
#include <vector>
#include "lsm/internal_key.h"
#include "lsm/memtable.h"
#include "lsm/sstable.h"
#include "lsm/version.h"

namespace lsm {

    class MergeOperator;

    class DBIterator {
    public:
        // 功能: 从读视图构造归并迭代器（调用方保证 sv 已 Ref；本类接管引用，
        //   析构 Unref）。snapshot_seq = 可见性上界（含）。
        //   prefix 非空 = 前缀模式：只遍历以 prefix 开头的 user key，越过前缀
        //   范围自动停止（Valid()=false），供前缀扫描避免扫全库。
        //   merge_op 非空时，遍历会收集该 key 的 merge operand 并 FullMerge（与
        //   点查 Get 同一口径）；空则只返回数据区 value。
        DBIterator(SuperVersion* sv, uint64_t snapshot_seq, std::string prefix = {},
            std::shared_ptr<const MergeOperator> merge_op = nullptr);
        ~DBIterator();
        // 确定性故障注入钩子：下一次 Advance 抛出 bad_alloc。
        static void FailNextAdvanceForTesting() noexcept;
        DBIterator(const DBIterator&) = delete;
        DBIterator& operator=(const DBIterator&) = delete;

        // 是否指向有效记录（可见的最新版本；墓碑已跳过）。
        bool Valid() const noexcept { return valid_; }
        // 当前 user key / value（指向内部缓冲，Next/Seek 后失效）。
        Slice Key() const noexcept { return Slice(user_key_); }
        Slice Value() const noexcept { return Slice(value_); }
        // 首个错误（I/O/损坏）；OK 表示正常。Valid=false 且 status 非 OK 时
        // 调用方应停止遍历。
        const Status& status() const noexcept { return status_; }

        // 前进到下一个可见 user key。
        void Next();
        // 定位到第一个 user key >= target 的可见记录（target 为 user key）。
        void Seek(const Slice& target);
        // 定位到全库最小可见 user key。
        void SeekToFirst() { Seek(Slice()); }

    private:
        // 一个归并源：memtable，或一层不相交 SST（按 user key 拼成一条游标）。
        // 重叠层仍是每文件一个源，优先级为文件号新→旧。
        struct Source {
            int priority = 0;                          // 新→旧序号
            const MemTable* mem_host = nullptr;        // 宿主（Seek 回退重建用）
            std::unique_ptr<MemTable::Iterator> mem_it;
            struct SstSpan {
                const TableReader* reader = nullptr;
                std::string smallest_user;
                std::string largest_user;
            };
            std::vector<SstSpan> sst_files;            // 不相交层：key 升序；重叠层：单文件
            size_t sst_index = 0;
            std::unique_ptr<TableReader::Iterator> sst_it;

            bool Valid() const {
                if (mem_it) return mem_it->Valid();
                return sst_it && sst_it->Valid();
            }
            Slice IKey() const { return mem_it ? mem_it->Key() : sst_it->Key(); }
            Slice Value() const { return mem_it ? mem_it->Value() : sst_it->Value(); }
            Status Err() const {
                if (mem_it) return Status::OK();
                return sst_it ? sst_it->status() : Status::OK();
            }
            void Next() {
                if (mem_it) { mem_it->Next(); return; }
                if (!sst_it) return;
                sst_it->Next();
                while (sst_it && !sst_it->Valid() && sst_it->status().ok() &&
                    sst_index + 1 < sst_files.size()) {
                    ++sst_index;
                    sst_it = std::make_unique<TableReader::Iterator>(
                        sst_files[sst_index].reader);
                }
            }
            // 定位到第一个 user key >= target 的数据记录。空 target = 表头。
            void SeekSst(const Slice& target) {
                sst_it.reset();
                sst_index = 0;
                if (sst_files.empty()) return;
                size_t lo = 0;
                size_t hi = sst_files.size();
                if (!target.empty()) {
                    while (lo < hi) {
                        const size_t mid = lo + (hi - lo) / 2;
                        if (CompareUserKeys(Slice(sst_files[mid].largest_user), target) < 0)
                            lo = mid + 1;
                        else
                            hi = mid;
                    }
                }
                if (lo >= sst_files.size()) return;
                sst_index = lo;
                sst_it = std::make_unique<TableReader::Iterator>(
                    sst_files[sst_index].reader, TableReader::Iterator::Deferred{});
                sst_it->Seek(target);
                while (sst_it && !sst_it->Valid() && sst_it->status().ok() &&
                    sst_index + 1 < sst_files.size()) {
                    ++sst_index;
                    sst_it = std::make_unique<TableReader::Iterator>(
                        sst_files[sst_index].reader, TableReader::Iterator::Deferred{});
                    sst_it->Seek(target);
                }
            }
        };

        // 收集全部源并按优先级排序（构造时一次）。
        void BuildSources();
        // Seek 回退时重建单个源迭代器（从头开始）。
        void RebuildSource(Source* s);
        // 把各源推进到 user key >= target，并归并出当前最小可见记录。
        void SeekInternal(const Slice& target);
        // 从各源当前游标归并出下一个可见 user key（跳过旧版本/墓碑/超快照）。
        void Advance();
        // 前缀模式判断：key 是否以 prefix_ 开头（prefix_ 空 = 全量，恒真）。
        bool InPrefix(const Slice& key) const noexcept {
            return prefix_.empty() ||
                (key.size() >= prefix_.size() &&
                    std::memcmp(key.data(), prefix_.data(), prefix_.size()) == 0);
        }
        // 返回覆盖 key 的最大 range tombstone seq（0 = 无覆盖），供归并时遮蔽
        // 被 DeleteRange 删除的旧版本（点记录 Get 与迭代器遍历语义一致）。
        uint64_t RangeTombstoneSeq(const Slice& key) const;
        // 收集 key 的 min_seq < seq <= snapshot_seq 的 merge operand（旧→新），
        // 返回 true 表示有 operand。与点查 Get 的 TryMerge 同口径。
        bool CollectMergeOperands(const Slice& key, uint64_t min_seq,
            std::vector<std::string>* out) const;

        SuperVersion* sv_;                 // 持有的读视图（析构 Unref）
        uint64_t snapshot_seq_;            // 可见性上界
        std::string prefix_;               // 前缀模式的前缀（空 = 全量遍历）
        std::shared_ptr<const MergeOperator> merge_op_;  // Merge 算子（空 = 不合并）
        std::vector<std::unique_ptr<Source>> sources_;  // 按优先级新→旧
        // meta 区 operand 的 user_key（去重 + 升序），供迭代器归并时补全
        // 「数据区无可见记录、但 operand 可见」的 key（纯 Merge 或墓碑在快照之后）。
        std::vector<std::string> meta_keys_;
        size_t meta_keys_idx_ = 0;         // 下一个待处理的 meta key 下标
        std::string user_key_;             // 当前可见 user key（稳定存储）
        std::string value_;                // 当前可见 value（稳定存储）
        std::string scratch_uk_;           // Advance 的最小 user key 缓冲（避免每键分配）
        bool valid_ = false;
        Status status_;
    };

} // namespace lsm