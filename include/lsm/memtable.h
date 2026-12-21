// ============================================================================
// 文件: include/lsm/memtable.h
// 模块: 内存表（memtable）
// 职责: 承接写入的最新数据，提供 MVCC 点查与有序迭代，满了轮转为 immutable
//   后由 flush 落成 SST。
//
// 设计要点:
//   - 两种实现：kSkipList（默认，分片跳表）与 kAppendOnlySimd（flat_memtable，
//     追加式有序数组 + SIMD 比较）。
//   - 分片写：user key 经 FNV-1a 哈希取模选分片，各分片独立 Arena/跳表/互斥锁，
//     不同分片写者互不竞争（实测 memtable_lock 争用恒 0）。
//   - internal key = user_key + seq + type，排序 user_key 升序、seq 降序，
//     FindGE(user_key, snapshot_seq) 一步命中可见最新版本。
//   - 迭代器对多个分片做 min-heap k 路归并，Next() O(log 分片数)。
// 性能相关: 分片数按字节预算取到 kMaxShards，不再卡在核数上
//   （ComputeOptimalShards）。小核数机器上卡核数会让多写线程撞同一把锁。
// 注意事项: kSkipList 的 Add 内部自带分片锁（IsThreadSafeAdd=true）；
//   flat 路径写者须由上层 DB::memtable_mu_ 串行化。读路径全程无写锁。
// ============================================================================
#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>
#include "lsm/arena.h"
#include "lsm/flat_memtable.h"
#include "lsm/internal_key.h"
#include "lsm/meta_block.h"
#include "lsm/metrics.h"
#include "lsm/options.h"
#include "lsm/skiplist.h"

namespace lsm {

    // internal key 比较器仿函数：委托 CompareInternal——
    // user_key 字节序升序，同 user_key 时 seq 降序（新版本排前）、type 降序。
    struct InternalComparator {
        int operator()(const Slice& a, const Slice& b) const {
            return CompareInternal(a, b);
        }
    };

    // 内存表门面：按类型分派到分片跳表或 AppendOnlySimdTable，
    // 对外统一 Add/Get/迭代/统计接口。
    class MemTable {
    public:
        // 分片上限 16：限制锁/数组开销，且保证 shards 为 2 的幂以便位与取模。
        static constexpr int kMaxShards = 16;
        using Table = SkipList<InternalComparator>;  // 单分片跳表类型

        // 默认构造：单分片跳表。
        MemTable() : MemTable(MemTableType::kSkipList, 1) {}

        // 功能: 按实现类型构造 memtable。
        // 参数: type 实现类型；shards 期望分片数（向上取 2 的幂，封顶 kMaxShards）。
        // 线程安全: 构造期单线程。跳表路径为每个分片建独立 Arena + 跳表；
        //   flat 路径整表一个 AppendOnlySimdTable（内部自带 32 分片索引）。
        explicit MemTable(MemTableType type, int shards = 1)
            : type_(type), num_shards_(NormalizeShards(shards)) {
            if (type_ == MemTableType::kSkipList) {
                for (int i = 0; i < num_shards_; ++i) {
                    arenas_[i] = std::make_unique<Arena>();
                    tables_[i] = std::make_unique<Table>(InternalComparator{},
                        arenas_[i].get());
                }
            }
            else {
                flat_ = std::make_unique<AppendOnlySimdTable>();
            }
        }

        // 功能: 计算最优分片数。用户显式指定则规整后直接用；否则按字节预算
        //   取满：预算/512KiB，向上取 2 的幂，封顶 kMaxShards。
        // 原理: 分片锁是互斥的。分片数应尽量大于并发写线程，而不是等于核数。
        //   2 核上跑 2 个写线程时若只有 2 片，约一半插入撞同一把锁，总吞吐
        //   会低于单线程。512KiB 下限避免小 memtable 被切得过碎。
        // 参数: opt 配置项。返回: 2 的幂分片数（1..kMaxShards）。无状态，可并发。
        static int ComputeOptimalShards(const Options& opt) {
            if (opt.memtable_shards > 0)
                return NormalizeShards(opt.memtable_shards);
            constexpr size_t kMinShardBytes = 512 * 1024;  // 每分片最小预算（字节）
            size_t budget = opt.memtable_bytes > 0 ? opt.memtable_bytes
                : (64ull * 1024 * 1024);
            int max_by_bytes = static_cast<int>(budget / kMinShardBytes);
            if (max_by_bytes < 1) max_by_bytes = 1;
            if (max_by_bytes > kMaxShards) max_by_bytes = kMaxShards;
            int n = 1;
            // 向上取 2 的幂：使 ShardOf 可用位与代替取模。
            while (n < max_by_bytes && n < kMaxShards) n <<= 1;
            return n;
        }

        MemTableType type() const noexcept { return type_; }          // 实现类型（构造后不变）
        int num_shards() const noexcept { return num_shards_; }        // 跳表分片数（构造后不变）

        // Meta 区域: range tombstone 和 merge operand 的存储
        // 不进入 data 序列（不调用 Add），不影响 CompareInternal 排序
        void AddRangeTombstone(const std::string& begin, const std::string& end,
            uint64_t seq, MemTableWriteMetrics* metrics = nullptr) {
            std::unique_lock<std::mutex> lk(meta_mu_, std::defer_lock);
            {
                ScopedDurationRecorder wait_timer(metrics ? metrics->meta_lock_wait : nullptr, metrics != nullptr);
                lk.lock();
            }
            ScopedDurationRecorder append_timer(metrics ? metrics->meta_append : nullptr, metrics != nullptr);
            meta_range_tombstones_.push_back({ begin, end, seq });
            if (metrics && metrics->meta_records)
                metrics->meta_records->fetch_add(1, std::memory_order_relaxed);
            // meta 统计计入轮转阈值：纯 DeleteRange 表也受 memtable_entries/
            // memtable_bytes 约束（见 size_/bytes_ 旁注释）。
            meta_entries_.fetch_add(1, std::memory_order_relaxed);
            meta_bytes_.fetch_add(begin.size() + end.size(), std::memory_order_relaxed);
        }
        void AddMergeOperand(const std::string& key, const std::string& operand,
            uint64_t seq, MemTableWriteMetrics* metrics = nullptr) {
            std::unique_lock<std::mutex> lk(meta_mu_, std::defer_lock);
            {
                ScopedDurationRecorder wait_timer(metrics ? metrics->meta_lock_wait : nullptr, metrics != nullptr);
                lk.lock();
            }
            ScopedDurationRecorder append_timer(metrics ? metrics->meta_append : nullptr, metrics != nullptr);
            if (metrics && metrics->meta_records)
                metrics->meta_records->fetch_add(1, std::memory_order_relaxed);
            // 历史 operand 发布后不可变。Put/Delete
            // 会按序列号覆盖它们；回收推迟到该 memtable
            // 不再被任何固定读视图可达之后。
            meta_merge_operands_.push_back({ key, operand, seq });
            // meta 统计计入轮转阈值：纯 Merge 表也受 memtable_entries/
            // memtable_bytes 约束。
            meta_entries_.fetch_add(1, std::memory_order_relaxed);
            meta_bytes_.fetch_add(key.size() + operand.size(), std::memory_order_relaxed);
        }
        // 返回覆盖 key 的最大 seq <= snap_seq 的 range tombstone 序列号（0 = 无覆盖）
        uint64_t MetaIsCoveredByRangeTombstone(const Slice& key,
            uint64_t snap_seq) const {
            std::lock_guard<std::mutex> lk(meta_mu_);
            uint64_t max_seq = 0;
            for (const auto& rt : meta_range_tombstones_) {
                if (rt.seq > snap_seq) continue;
                if (rt.Covers(key) && rt.seq > max_seq) max_seq = rt.seq;
            }
            return max_seq;
        }
        // 收集 user_key 的所有 min_seq < seq <= snap_seq 的 merge operand
        bool MetaCollectMergeOperands(const Slice& user_key, uint64_t snap_seq,
            uint64_t min_seq, std::vector<MergeOperand>* out) const {
            std::lock_guard<std::mutex> lk(meta_mu_);
            bool found = false;
            for (const auto& mo : meta_merge_operands_) {
                if (mo.seq > snap_seq || mo.seq <= min_seq) continue;
                if (mo.user_key != user_key) continue;
                out->push_back(mo);
                found = true;
            }
            return found;
        }
        // 获取 meta 数据（供 flush 写入 SST meta block）
        void GetMetaForFlush(std::vector<RangeTombstone>* rts,
            std::vector<MergeOperand>* mos) const {
            std::lock_guard<std::mutex> lk(meta_mu_);
            *rts = meta_range_tombstones_;
            *mos = meta_merge_operands_;
        }
        bool HasMeta() const {
            std::lock_guard<std::mutex> lk(meta_mu_);
            return !meta_range_tombstones_.empty() || !meta_merge_operands_.empty();
        }
        // 精确类型快路径：读路径分别判断是否需要查询 tombstone / Merge meta。
        bool HasRangeTombstones() const {
            std::lock_guard<std::mutex> lk(meta_mu_);
            return !meta_range_tombstones_.empty();
        }
        bool HasMergeOperands() const {
            std::lock_guard<std::mutex> lk(meta_mu_);
            return !meta_merge_operands_.empty();
        }
        // Add 是否内部自带并发保护：跳表路径 true（分片锁）；flat 路径 false，
        // 须由上层 DB::memtable_mu_ 串行化写者。
        bool IsThreadSafeAdd() const noexcept {
            return type_ == MemTableType::kSkipList;
        }

        // 功能: 写入一条记录（Put 或 Delete/tombstone）。
        // 原理: user key 哈希选分片，只锁该分片的 shard_mu_——不同 key 大概率
        //   落不同分片，写者并行、几乎无锁竞争（实测 memtable_lock 恒 0）。
        //   锁外做 internal key 编码与统计累加，缩短临界区。
        // 参数: seq 全局递增序列号（MVCC 版本）；user_key 用户键；value 值
        //   （删除时为空）；type kValue/kDeletion。返回: 无。
        // 线程安全: 跳表路径可多线程并发调用；flat 路径需上层串行化。
        void Add(uint64_t seq, const std::string& user_key,
            const std::string& value, ValueType type,
            MemTableWriteMetrics* metrics = nullptr) {
            if (flat_) {
                flat_->Add(seq, user_key, value, type, metrics);
                return;
            }
            uint32_t h = 0;
            const size_t ikey_len = user_key.size() + 8;
            char stack_ikey[256];
            std::string heap_ikey;
            char* ikey_buf = stack_ikey;
            {
                ScopedDurationRecorder key_timer(metrics ? metrics->key_encode : nullptr, metrics != nullptr);
                h = ShardOf(user_key);
                if (ikey_len > sizeof(stack_ikey)) {
                    heap_ikey.resize(ikey_len);
                    ikey_buf = heap_ikey.data();
                    if (metrics && metrics->skiplist_key_heap_fallbacks)
                        metrics->skiplist_key_heap_fallbacks->fetch_add(1, std::memory_order_relaxed);
                }
                if (!user_key.empty())
                    std::memcpy(ikey_buf, user_key.data(), user_key.size());
                EncodeFixed64BE(ikey_buf + user_key.size(),
                    (seq << 8) | static_cast<uint8_t>(type));
            }
            const size_t add_bytes = ikey_len + value.size();
            {
                std::unique_lock shard_lock(shard_mu_[h], std::defer_lock);
                {
                    ScopedDurationRecorder lock_timer(
                        metrics ? metrics->shard_lock_wait : nullptr, metrics != nullptr);
                    shard_lock.lock();
                }
                tables_[h]->Insert(Slice(ikey_buf, ikey_len), Slice(value), metrics);
            }
            // MemTable 级别的总量镜像与 SkipList shard 内部统计分开测量。
            // 两次 relaxed 原子只服务轮转阈值/容量快照，不承担数据发布语义。
            {
                ScopedDurationRecorder accounting_timer(
                    metrics ? metrics->global_accounting : nullptr, metrics != nullptr);
                size_.fetch_add(1, std::memory_order_relaxed);
                bytes_.fetch_add(add_bytes, std::memory_order_relaxed);
            }
        }

        // 点查结果：found 是否命中；value 值拷贝；type kValue=存在 / kDeletion=墓碑；
        // seq 命中记录的序列号（供与 range tombstone 的 seq 比较遮蔽先后）。
        struct Lookup {
            bool        found = false;
            std::string value;
            ValueType   type = ValueType::kValue;
            uint64_t    seq = 0;
        };

        // 功能: MVCC 点查——返回 user_key 在 snapshot_seq 快照下可见的最新记录
        //   （可能是墓碑 kDeletion，由调用方决定终止查找）。
        // 原理: 构造 target=(user_key, snapshot_seq, kValue)。因排序为
        //   user_key 升序 + seq 降序，FindGE(target) 命中的第一个节点恰是
        //   该 key 中 seq <= snapshot 的最新版本，一次 O(log n) 查找完成。
        // 参数: user_key 用户键；snapshot_seq 读快照序列号。
        // 返回: Lookup（found=false 表示本表无可见版本）。
        // 线程安全: 无锁读，可与写者并发（跳表 release/acquire 协议）。
        Lookup Get(const std::string& user_key, uint64_t snapshot_seq) const {
            // 分支：flat 实现走其快照索引二分路径。
            if (flat_) {
                auto r = flat_->Get(user_key, snapshot_seq);
                Lookup out;
                out.found = r.found;
                out.value = std::move(r.value);
                out.type = r.type;
                out.seq = r.seq;
                return out;
            }
            Lookup r;
            const uint32_t h = ShardOf(user_key);
            const size_t ikey_len = user_key.size() + 8;
            char stack_ikey[256];
            std::string heap_ikey;
            char* ikey_buf = stack_ikey;
            if (ikey_len > sizeof(stack_ikey)) {
                heap_ikey.resize(ikey_len);
                ikey_buf = heap_ikey.data();
            }
            if (!user_key.empty())
                std::memcpy(ikey_buf, user_key.data(), user_key.size());
            EncodeFixed64BE(ikey_buf + user_key.size(),
                (snapshot_seq << 8) | static_cast<uint8_t>(ValueType::kValue));
            const auto* n = tables_[h]->FindGE(Slice(ikey_buf, ikey_len));
            if (!n) return r;                       // 表尾：无 >= target 的节点
            Slice k = n->Key();
            if (k.size() < 8) return r;             // 防御：internal key 至少含 8 字节 tag
            size_t ul = k.size() - 8;               // user_key 部分长度
            // 命中节点可能是别的 user key（本 key 完全不存在），逐字节校验。
            if (ul != user_key.size()) return r;
            if (std::memcmp(k.data(), user_key.data(), ul) != 0) return r;
            uint64_t tag = DecodeFixed64BE(k.data() + ul);  // 高 56 位 seq + 低 8 位 type
            // 防御性再验可见性：正常路径 FindGE 已保证 seq <= snapshot。
            if ((tag >> 8) > snapshot_seq) return r;
            r.found = true;
            r.seq = tag >> 8;
            Slice v = n->Value();
            r.value.assign(v.data(), v.size());
            r.type = static_cast<ValueType>(tag & 0xFF);
            return r;
        }

        // k-way merge：min-heap 维护各 shard 当前最小 internal key 的下标，
        // Next() 从 O(N) 降到 O(log N)。
        // 全表有序迭代器：对 num_shards_ 个分片跳表做 k 路归并，
        // 输出全局 internal key 升序（供 flush 构建 SST）。
        // 线程安全: 迭代器单线程使用；底层跳表读无锁，可与写者并发。
        class Iterator {
        public:
            Iterator() = default;                                  // 空迭代器（Invalid）
            Iterator(const Iterator&) = delete;                    // 禁拷贝：持有堆与游标状态
            Iterator& operator=(const Iterator&) = delete;
            Iterator(Iterator&&) noexcept = default;               // 可移动
            Iterator& operator=(Iterator&&) noexcept = default;

            // 功能: 构造并定位到全表最小 internal key。
            // 原理: 每个分片一个第 0 层迭代器；把有效分片下标入 min-heap，
            //   堆顶即全局最小。flat 路径直接复用其预归并迭代器。
            explicit Iterator(const MemTable* mem)
                : flat_(mem->flat_ != nullptr), num_shards_(mem->num_shards_) {
                if (flat_) {
                    flat_it_ = mem->flat_->NewIterator();
                }
                else {
                    for (int i = 0; i < num_shards_; ++i)
                        skip_its_[i] = mem->tables_[i]->NewIterator();
                    heap_.reserve(static_cast<size_t>(num_shards_));
                    // 只有非空分片入堆；make_heap 用反比 Cmp 实现最小堆语义。
                    for (int i = 0; i < num_shards_; ++i)
                        if (skip_its_[i].Valid()) heap_.push_back(i);
                    std::make_heap(heap_.begin(), heap_.end(), Cmp{ this });
                    Load();
                }
            }

            bool Valid() const noexcept {                          // 是否还有未遍历记录
                return flat_ ? flat_it_.Valid() : valid_;
            }
            Slice Key() const noexcept {                           // 当前 internal key（零拷贝）
                return flat_ ? flat_it_.Key() : cur_key_;
            }
            Slice Value() const noexcept {                         // 当前 value（零拷贝）
                return flat_ ? flat_it_.Value() : cur_value_;
            }
            // 功能: 推进到下一条全局最小记录，O(log 分片数)。
            // 原理: 堆顶分片前进一步后调整堆——仍有效则下沉回堆（push_heap），
            //   耗尽则移出堆；随后 Load 缓存新堆顶的 key/value。
            void Next() {
                if (flat_) { flat_it_.Next(); return; }
                if (!valid_) return;
                skip_its_[cur_shard_].Next();
                // pop_heap 把旧堆顶换到末尾；据其新状态决定回堆还是剔除。
                std::pop_heap(heap_.begin(), heap_.end(), Cmp{ this });
                if (skip_its_[heap_.back()].Valid())
                    std::push_heap(heap_.begin(), heap_.end(), Cmp{ this });
                else
                    heap_.pop_back();
                Load();
            }

        private:
            // 堆比较器：比较两个分片当前游标处的 internal key。
            struct Cmp {
                const Iterator* it;
                bool operator()(int a, int b) const {
                    // make_heap 是大顶堆，反比使最小 key 位于堆顶
                    return CompareInternal(it->skip_its_[a].Key(),
                        it->skip_its_[b].Key()) > 0;
                }
            };

            // 缓存堆顶（全局最小）分片的当前 key/value，供 Key()/Value() 零成本返回。
            void Load() {
                valid_ = !heap_.empty();
                if (valid_) {
                    cur_shard_ = heap_.front();
                    cur_key_ = skip_its_[cur_shard_].Key();
                    cur_value_ = skip_its_[cur_shard_].Value();
                }
            }

            bool flat_ = false;                                    // true=flat 路径，false=分片跳表
            int  num_shards_ = 1;                                  // 参与归并的分片数
            AppendOnlySimdTable::Iterator flat_it_{};              // flat 路径的预归并迭代器
            std::array<Table::Iterator, kMaxShards> skip_its_{};   // 各分片第 0 层游标
            std::vector<int> heap_;                                // min-heap：有效分片下标
            int  cur_shard_ = -1;                                  // 当前堆顶分片下标；-1=无效
            Slice cur_key_{};                                      // 当前 internal key 缓存视图
            Slice cur_value_{};                                    // 当前 value 缓存视图
            bool valid_ = false;                                   // 堆非空即有效
        };

        // 创建全表有序迭代器；无锁，可并发调用。
        Iterator NewIterator() const { return Iterator(this); }

        // 条目数（条），用于轮转阈值判断；relaxed 读，瞬时近似值。
        // 计点记录 + meta（range tombstone / merge operand），纯 meta 表也能触发轮转。
        size_t Size() const noexcept {
            const size_t base = flat_ ? flat_->Size() : size_.load(std::memory_order_relaxed);
            return base + meta_entries_.load(std::memory_order_relaxed);
        }
        // internal key + value 逻辑字节数，用于 memtable_bytes 轮转阈值。
        // 计点记录 + meta user 字节之和。
        size_t Bytes() const noexcept {
            const size_t base = flat_ ? flat_->Bytes() : bytes_.load(std::memory_order_relaxed);
            return base + meta_bytes_.load(std::memory_order_relaxed);
        }
        // 实际占用内存（字节）：跳表路径累加各分片 Arena 已分配块；
        // 含节点头/指针/块内碎片，通常大于 Bytes()。用于内存核算。
        size_t MemoryUsage() const noexcept {
            if (flat_) return flat_->MemoryUsage();
            size_t total = 0;
            for (int i = 0; i < num_shards_; ++i) total += arenas_[i]->MemoryUsage();
            return total;
        }

    private:
        friend class Iterator;

        // Meta 区域: range tombstone + merge operand（独立于 data 序列）
        mutable std::mutex meta_mu_;
        std::vector<RangeTombstone> meta_range_tombstones_;
        std::vector<MergeOperand>   meta_merge_operands_;

        // 分片数规整：向上取 2 的幂并封顶 kMaxShards，保证位与取模合法。
        static int NormalizeShards(int shards) {
            if (shards <= 1) return 1;
            int n = 1;
            while (n < shards && n < kMaxShards) n <<= 1;
            return n;
        }

        // user key → 分片下标。num_shards_ 为 2 的幂，位与等价取模且更快。
        uint32_t ShardOf(const std::string& user_key) const noexcept {
            // 与 AppendOnlySimdTable 共用同一份 FNV-1a 实现，避免分片分布分叉。
            return HashUserKeyFNV1a(user_key.data(), user_key.size()) &
                static_cast<uint32_t>(num_shards_ - 1);
        }

        MemTableType type_;                                        // 实现类型，构造后不变
        int num_shards_ = 1;                                       // 跳表分片数（2 的幂），构造后不变
        std::array<std::unique_ptr<Arena>, kMaxShards> arenas_;    // 各分片独立 Arena；受对应 shard_mu_ 保护
        std::array<std::unique_ptr<Table>, kMaxShards> tables_;    // 各分片跳表；写受 shard_mu_，读无锁
        std::array<std::mutex, kMaxShards> shard_mu_;              // 分片写锁：同分片写者串行化的唯一互斥点
        std::atomic<size_t> size_{ 0 };                            // 条目数（条）；relaxed 统计
        std::atomic<size_t> bytes_{ 0 };                           // 逻辑字节数；relaxed 统计
        // meta 区统计（range tombstone + merge operand）：与点记录同口径计入
        // Size()/Bytes()，使纯 Merge/DeleteRange 表也能触发 memtable_entries/
        // memtable_bytes 自动轮转（否则 max_wal_bytes=0 时永不封存）。
        std::atomic<size_t> meta_entries_{ 0 };                    // meta 条数；relaxed 统计
        std::atomic<size_t> meta_bytes_{ 0 };                      // meta 逻辑字节数（user 字节之和）
        std::unique_ptr<AppendOnlySimdTable> flat_;                // flat 实现；非空即走 flat 路径，写需上层串行化
    };

} // namespace lsm