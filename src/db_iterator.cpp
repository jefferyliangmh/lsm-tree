// ============================================================================
// 文件: src/db_iterator.cpp
// 模块: DB 级归并迭代器实现（计划 C.6）
// 运行逻辑总览:
//   构造时从 SuperVersion 收集全部有序源（mutable memtable → immutable
//   新→旧 → L0 文件号降序 → L1+ 层浅→深），优先级即新旧序。Seek/Next 时
//   各源游标停在 user key >= 目标处；取最小 user key，按优先级找第一个
//   seq <= 快照值 的版本——值则输出，墓碑则遮蔽该 key 继续下一 key。
// 正确性要点:
//   - 同 user key 的新旧版本可能分散多源；优先级最高源的可见版本即答案，
//     其余源的同 key 记录全部跳过（ newest-wins，与 Get 语义一致）。
//   - 快照过滤: seq > snapshot_seq 的记录不可见，跳过继续找同 key 更旧版本。
//   - 迭代期间持有 SuperVersion 引用，flush/compaction 换版不回收本视图。
// ============================================================================
#include "lsm/db_iterator.h"
#include "lsm/merge_operator.h"
#include "meta_query.h"
#include "read_primitive.h"

#include <algorithm>
#include <atomic>
#include <new>
#include <set>

namespace lsm {
    namespace {
        std::atomic<bool> g_fail_next_iterator_advance_for_testing{ false };
    }

    void DBIterator::FailNextAdvanceForTesting() noexcept {
        g_fail_next_iterator_advance_for_testing.store(true, std::memory_order_release);
    }

    DBIterator::DBIterator(SuperVersion* sv, uint64_t snapshot_seq, std::string prefix,
        std::shared_ptr<const MergeOperator> merge_op)
        : sv_(sv), snapshot_seq_(snapshot_seq), prefix_(std::move(prefix)),
          merge_op_(std::move(merge_op)) {
        // Construction owns the caller's SuperVersion reference from entry.
        // If building source vectors or the initial seek allocates unsuccessfully,
        // return a valid error iterator so the caller can inspect status().
        try {
            BuildSources();
            SeekInternal(Slice());
        }
        catch (...) {
            valid_ = false;
            status_ = Status(Code::kIOError);
        }
    }

    DBIterator::~DBIterator() {
        // Source iterators retain raw pointers to their MemTable/TableReader
        // hosts. Those hosts are owned by sv_; destroy every child iterator
        // before dropping the final SuperVersion reference, otherwise an RCU
        // purge may reclaim the hosts while sources_ is still being destroyed.
        sources_.clear();
        meta_keys_.clear();
        if (sv_) {
            sv_->Unref();
            sv_ = nullptr;
        }
    }

    // 收集全部源，优先级新→旧：mutable(0) → immutable(1..n，新→旧) →
    // L0 文件号降序 → L1+ 层浅→深（层内按 key 升序，同层不相交或重叠都
    // 只需一个源内有序即可；L0 重叠层每文件一个源，按文件号降序定优先级）。
    void DBIterator::BuildSources() {
        int prio = 0;
        auto add_mem = [&](const std::shared_ptr<MemTable>& mem) {
            if (!mem) return;
            auto s = std::make_unique<Source>();
            s->priority = prio++;
            s->mem_host = mem.get();
            s->mem_it = std::make_unique<MemTable::Iterator>(mem.get());
            sources_.push_back(std::move(s));
        };
        add_mem(sv_->mutable_mem);
        // immutable_mems 存储序为旧→新（入队顺序）；Get 逆序遍历即新→旧，
        // 此处同样逆序建源，保证优先级新→旧（newest-wins）。
        for (auto it = sv_->immutable_mems.rbegin();
            it != sv_->immutable_mems.rend(); ++it) add_mem(*it);

        if (sv_->version) {
            const auto& levels = sv_->version->levels;
            // L0：文件号降序（新→旧）。levels[0] 已按文件号降序存放。
            if (!levels.empty()) {
                for (const auto& f : levels[0]) {
                    if (!f.reader) continue;
                    auto s = std::make_unique<Source>();
                    s->priority = prio++;
                    s->sst_host = f.reader.get();
                    s->sst_it = std::make_unique<TableReader::Iterator>(f.reader.get());
                    sources_.push_back(std::move(s));
                }
            }
            // L1+：层浅→深；层内文件按 key 升序且不相交（或历史重叠按
            // OrderByNumberDesc 新→旧）。为保 newest-wins，重叠层按文件号
            // 降序逐文件建源；不相交层顺序无碍（同 key 不会跨文件）。
            for (size_t lv = 1; lv < levels.size(); ++lv) {
                if (sv_->version->IsLevelDisjoint(static_cast<int>(lv))) {
                    for (const auto& f : levels[lv]) {
                        if (!f.reader) continue;
                        auto s = std::make_unique<Source>();
                        s->priority = prio++;
                        s->sst_host = f.reader.get();
                        s->sst_it = std::make_unique<TableReader::Iterator>(f.reader.get());
                        sources_.push_back(std::move(s));
                    }
                }
                else {
                    const auto& order = sv_->version->OrderByNumberDesc(static_cast<int>(lv));
                    for (uint32_t idx : order) {
                        const auto& f = levels[lv][idx];
                        if (!f.reader) continue;
                        auto s = std::make_unique<Source>();
                        s->priority = prio++;
                        s->sst_host = f.reader.get();
                        s->sst_it = std::make_unique<TableReader::Iterator>(f.reader.get());
                        sources_.push_back(std::move(s));
                    }
                }
            }
        }
        // sources_ 已按优先级升序（新→旧）。

        // 收集 meta 区 operand key（seq <= snapshot_seq_），去重 + 升序，供归并补全
        // 「数据区无可见记录、但 operand 可见」的 key（纯 Merge 或墓碑在快照之后）。
        if (merge_op_) {
            std::set<std::string> keys;
            auto collect = [&](const std::vector<MergeOperand>& mos) {
                for (const auto& mo : mos) {
                    if (mo.seq > snapshot_seq_) continue;
                    keys.insert(mo.user_key);
                }
            };
            std::vector<RangeTombstone> rts;
            std::vector<MergeOperand> mos;
            if (sv_->mutable_mem) {
                sv_->mutable_mem->GetMetaForFlush(&rts, &mos);
                collect(mos);
            }
            for (const auto& imm : sv_->immutable_mems) {
                if (!imm) continue;
                mos.clear();
                imm->GetMetaForFlush(&rts, &mos);
                collect(mos);
            }
            if (sv_->version) {
                for (const auto& level_files : sv_->version->levels) {
                    for (const auto& f : level_files) {
                        if (f.has_meta && f.reader) {
                            const auto* pmos = f.reader->MetaMergeOperands();
                            if (pmos) collect(*pmos);
                        }
                    }
                }
            }
            meta_keys_.assign(keys.begin(), keys.end());
            meta_keys_idx_ = 0;
        }
    }

    // Seek 回退：重建单个源迭代器（从头开始）。宿主指针在 BuildSources 记录，
    // 由 SuperVersion 引用保活，重建安全。
    void DBIterator::RebuildSource(Source* s) {
        if (s->mem_host) {
            s->mem_it = std::make_unique<MemTable::Iterator>(s->mem_host);
        }
        else if (s->sst_host) {
            s->sst_it = std::make_unique<TableReader::Iterator>(s->sst_host);
        }
    }

    // 各源游标推进到 user key >= target；然后归并出当前最小可见记录。
    // ★ Seek 可回退：源迭代器只能前进，若目标在当前游标之前（含已耗尽），
    //   重建该源迭代器从头推进。重建成本 O(源数)，Seek 非热路径可接受。
    void DBIterator::SeekInternal(const Slice& target) {
        valid_ = false;
        for (auto& s : sources_) {
            // 源已耗尽，或当前游标已越过 target → 重建从头。
            bool need_rebuild = !s->Valid();
            if (!need_rebuild) {
                const Slice ikey = s->IKey();
                if (ikey.size() < 8) { status_ = Status::Corruption("invalid internal key"); return; }
                need_rebuild = CompareUserKeys(UserKeyOf(ikey), target) > 0;
            }
            if (need_rebuild) RebuildSource(s.get());
            while (s->Valid()) {
                const Slice ikey = s->IKey();
                if (ikey.size() < 8) { status_ = Status::Corruption("invalid internal key"); return; }
                if (CompareUserKeys(UserKeyOf(ikey), target) >= 0) break;
                s->Next();
            }
            if (!s->Err().ok()) { status_ = s->Err(); return; }
        }
        // 重置 meta 区游标并推进到 >= target（否则 Seek 后沿用旧游标会漏 key）。
        meta_keys_idx_ = 0;
        while (meta_keys_idx_ < meta_keys_.size() &&
            CompareUserKeys(Slice(meta_keys_[meta_keys_idx_]), target) < 0) {
            ++meta_keys_idx_;
        }
        Advance();
    }

    // 归并主循环：取各源当前最小 user key；按优先级（sources_ 序）找该 key
    // 的第一个 seq <= snapshot 的版本：值→输出；墓碑→跳过该 key；全部版本
    // 超快照→跳过该 key。然后把所有源推进过该 key，继续下一轮。
    void DBIterator::Advance() {
        if (g_fail_next_iterator_advance_for_testing.exchange(
                false, std::memory_order_acq_rel))
            throw std::bad_alloc();
        valid_ = false;
        while (true) {
            // 找最小 user key（各源当前游标）。
            // ★ 必须拷贝到稳定存储：Slice 指向源迭代器内部缓冲，源 Next()
            //   会复用/改写该缓冲——若 min_uk 只存切片，推进循环里它会跟着
            //   变化，导致「跳过同 key」误吞后续键（漏键根因）。
            std::string min_buf;
            bool any = false;
            for (auto& s : sources_) {
                if (!s->Valid()) continue;
                const Slice uk = UserKeyOf(s->IKey());
                if (!any || CompareUserKeys(uk, Slice(min_buf)) < 0) {
                    min_buf.assign(uk.data(), uk.size());
                    any = true;
                }
            }

            // meta 区下一个 operand key。
            const bool has_meta = (meta_keys_idx_ < meta_keys_.size());
            if (!any && !has_meta) return;   // 数据区与 meta 区均耗尽

            // 决定当前 key：数据区 min_uk 与 meta 区 key 取较小者。
            std::string cur_key;
            bool from_meta = false;
            if (!any) {
                cur_key = meta_keys_[meta_keys_idx_];
                from_meta = true;
            }
            else if (!has_meta) {
                cur_key = min_buf;
            }
            else if (CompareUserKeys(Slice(meta_keys_[meta_keys_idx_]), Slice(min_buf)) < 0) {
                cur_key = meta_keys_[meta_keys_idx_];
                from_meta = true;
            }
            else {
                cur_key = min_buf;
            }
            const Slice min_uk(cur_key);
            // 前缀模式三分支：
            //   ① min_uk < prefix_：尚未进入前缀范围（如 SeekToFirst 时库里
            //      存在排序更小的异前缀键）——跳过该 key 继续前进，不能终止，
            //      否则前缀内数据被静默漏读；
            //   ② min_uk 以 prefix_ 开头：正常处理；
            //   ③ min_uk > 前缀上界（key 升序，一旦越过不会回来）→ 终止。
            if (!prefix_.empty() && !InPrefix(min_uk)) {
                if (CompareUserKeys(min_uk, Slice(prefix_)) < 0) {
                    // 把所有源与 meta 游标推进过该 key（与下方正常路径同口径）。
                    for (auto& s : sources_) {
                        while (s->Valid() && CompareUserKeys(UserKeyOf(s->IKey()), min_uk) == 0)
                            s->Next();
                        if (!s->Err().ok()) { status_ = s->Err(); return; }
                    }
                    while (meta_keys_idx_ < meta_keys_.size() &&
                        CompareUserKeys(Slice(meta_keys_[meta_keys_idx_]), min_uk) <= 0)
                        ++meta_keys_idx_;
                    continue;
                }
                return;
            }

            // 纯 operand key（数据区无该 key 记录）：收集 operand + FullMerge 输出。
            if (from_meta) {
                ++meta_keys_idx_;
                if (!merge_op_) continue;
                const uint64_t rt_seq = RangeTombstoneSeq(min_uk);
                std::vector<std::string> operands;
                if (CollectMergeOperands(min_uk, rt_seq, &operands)) {
                    MergeOperator::MergeInput in;
                    in.has_base = false;
                    in.operands = std::move(operands);
                    std::string merged;
                    if (!merge_op_->FullMerge(in, &merged)) {
                        const char* name = merge_op_->Name();
                        status_ = Status::IOError(std::string("MergeOperator::FullMerge failed: ") +
                            (name ? name : "<unnamed>"));
                        valid_ = false;
                        return;
                    }
                    user_key_.assign(cur_key);
                    value_ = std::move(merged);
                    valid_ = true;
                    return;
                }
                continue;  // 无可见 operand（被 tombstone 遮蔽）：继续下一 key。
            }

            // 按优先级找该 key 的可见最新版本。
            bool found_value = false;
            bool tombstone = false;
            uint64_t found_seq = 0;
            for (auto& s : sources_) {
                while (s->Valid() && CompareUserKeys(UserKeyOf(s->IKey()), min_uk) == 0) {
                    const Slice ikey = s->IKey();
                    const uint64_t seq = SeqOf(ikey);
                    if (seq <= snapshot_seq_) {
                        found_seq = seq;
                        // 该源优先级最高且可见——即答案（值或墓碑）。
                        if (TypeOf(ikey) == ValueType::kValue) {
                            user_key_.assign(min_uk.data(), min_uk.size());
                            const Slice v = s->Value();
                            value_.assign(v.data(), v.size());
                            found_value = true;
                        }
                        else {
                            tombstone = true;
                        }
                        break;
                    }
                    s->Next();   // 超快照版本：找同 key 更旧版本
                }
                if (!s->Err().ok()) { status_ = s->Err(); return; }
                if (found_value || tombstone) break;
            }

            // 把所有源推进过 min_uk（含未消费的同 key 旧版本）。
            for (auto& s : sources_) {
                while (s->Valid() && CompareUserKeys(UserKeyOf(s->IKey()), min_uk) == 0)
                    s->Next();
                if (!s->Err().ok()) { status_ = s->Err(); return; }
            }

            // 读原语：遮蔽 + merge 合并（唯一实现，与点查 Get 同口径）。
            const uint64_t rt_seq = RangeTombstoneSeq(min_uk);
            detail::RecordHit hit;
            hit.found = found_value || tombstone;
            hit.type = tombstone ? ValueType::kDeletion : ValueType::kValue;
            hit.seq = found_seq;
            hit.value = value_;
            const auto resolved = detail::ResolveWithMeta(
                sv_, merge_op_.get(), min_uk, snapshot_seq_, hit, rt_seq);
            if (!resolved.status.ok()) {
                status_ = resolved.status;
                valid_ = false;
                return;
            }
            if (resolved.found) {
                user_key_.assign(min_uk.data(), min_uk.size());
                value_ = std::move(resolved.value);
            }
            // ★ 同步输出标志：ResolveWithMeta 是纯函数，found_value/tombstone
            //   必须以 resolved.found 为准（否则被遮蔽的 key 仍按旧 found_value 输出）。
            found_value = resolved.found;
            tombstone = !resolved.found;

            // 数据区 key 处理完：推进 meta 区游标（若 meta 区同 key 已被处理）。
            // 必须复查下标——from_meta 分支已把游标推过 cur_key，可能已到末尾。
            if (meta_keys_idx_ < meta_keys_.size() &&
                meta_keys_[meta_keys_idx_] == cur_key) ++meta_keys_idx_;

            if (found_value) { valid_ = true; return; }
            // 墓碑或全超快照：继续下一 user key。
        }
    }

    // 返回覆盖 key 的最大 range tombstone seq（0 = 无覆盖）。委托 meta 查询原语。
    uint64_t DBIterator::RangeTombstoneSeq(const Slice& key) const {
        return detail::MetaRangeTombstoneSeq(sv_, key, snapshot_seq_);
    }

    // 收集 key 的 min_seq < seq <= snapshot_seq_ 的 merge operand（旧→新）。
    // 委托 meta 查询原语（与点查 Get 的 TryMerge 同口径）。
    bool DBIterator::CollectMergeOperands(const Slice& key, uint64_t min_seq,
        std::vector<std::string>* out) const {
        return detail::MetaCollectOperands(sv_, key, snapshot_seq_, min_seq, out);
    }

    void DBIterator::Next() {
        if (!valid_) return;
        // Advance 已把全部源推进过当前 key，直接归并下一 key。
        try {
            Advance();
        }
        catch (...) {
            valid_ = false;
            status_ = Status(Code::kIOError);
        }
    }

    void DBIterator::Seek(const Slice& target) {
        // status() is the first-error channel and remains sticky. Once a source
        // or allocation failed, a later Seek must not revive an iterator whose
        // source cursor state may already have been partially advanced.
        if (!status_.ok()) {
            valid_ = false;
            return;
        }
        try {
            SeekInternal(target);
        }
        catch (...) {
            valid_ = false;
            status_ = Status(Code::kIOError);
        }
    }

} // namespace lsm