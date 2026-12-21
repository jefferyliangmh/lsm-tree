// ============================================================================
// 文件: include/lsm/flat_memtable.h
// 模块: 内存表替代实现（AppendOnlySimdTable，"平坦 memtable"）
// 职责: 以追加式 chunk 存储 + 分片有序指针数组索引替代跳表，提供 Add/Get/迭代。
//
// 设计要点:
//   - 记录只追加进地址稳定的 chunk；索引是指向记录的指针数组（run），
//     按对数方法（二进制计数器）归并，单条插入摊销 O(log N)。
//   - 32 个 user-key 哈希分片；点查在各 run 上做无分支二分 + SIMD 键比较。
//   - 读者经 atomic<shared_ptr<Snapshot>> 获取不可变索引快照，写者整体替换
//     发布（COW），未改动分片/run 按 shared_ptr 共享，避免深拷贝。
// 适用场景: 有序数组缓存友好、二分无指针追逐，配合 AVX2 长键比较在
//   读多写少或键较长时优于跳表；作为 MemTableType::kAppendOnlySimd 可选路径。
// 性能相关: 点查 O(log N)×run 数（run 数 <= log2 N + 1）；迭代器构造时一次性
//   k 路归并摊平，遍历线性推进，服务 flush/compaction 全表扫描。
// 注意事项: 写者须由上层 DB::memtable_mu_ 串行化（本类写路径无内部锁）；
//   chunk 字节一经发布不可改写；SIMD 路径运行时 CPUID 分派，老 CPU 回退标量。
// ============================================================================
#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <queue>
#include <utility>
#include <vector>
#include "lsm/internal_key.h"
#include "lsm/metrics.h"

namespace lsm {

    // ============================================================================
    // AppendOnlySimdTable
    //
    // 替代 skiplist 的 memtable：
    //   - 记录只追加进稳定 chunk（地址发布后不再移动）。
    //   - 索引按 user key 分成 kShards 个分片，每个分片是一组"按年龄有序"的
    //     有序数组（run）。点查在每个 run 上做一次无分支二分。
    //   - user key >= 16B 走 SSE2；在 AVX2 机器上 >=32B 前缀走 AVX2。
    //
    // ★ 插入复杂度（对数方法 / logarithmic method）：
    //   新记录先成为长度为 1 的 run；当末尾两个 run 长度相等时归并成一个。
    //   于是每个分片的 run 长度从旧到新严格递减（1,2,4,8,... 的二进制计数器），
    //   run 数 <= log2(N)+1，单条插入摊销只搬动 O(log N) 个指针。
    //   旧实现每插入一条就深拷贝整个分片数组并 memmove，是 O(N)／条、O(N²)／表。
    //
    // ★ 年龄有序带来的读语义：归并只合并年龄相邻的 run，因此各 run 覆盖的
    //   sequence 区间互不相交且从旧到新递增。点查从最新的 run 往旧扫，
    //   第一个命中该 user key 的 run 就是最新版本，可以立即返回。
    //
    // 并发：写者由 MemTable 串行化（AppendOnlySimd 路径在 DB::memtable_mu_ 下）。
    // 读者通过 atomic<shared_ptr<Snapshot>> 拿到不可变索引；未改动的分片与
    // 未改动的 run 都按 shared_ptr 共享，chunk 字节一旦发布就不再改写。
    // ============================================================================
    class AppendOnlySimdTable {
        // 追加式存储块：记录字节顺序写入，地址一经发布不再移动/改写，
        // 因此索引里的裸指针始终有效。
        struct Chunk {
            explicit Chunk(size_t cap) : data(new char[cap]), cap(cap) {}
            std::unique_ptr<char[]> data;  // 块内存，独占所有权
            size_t cap = 0;                // 容量（字节）
            size_t used = 0;               // 已用字节数；仅写者线程访问
        };

        // 记录布局: [4B klen][4B vlen][key bytes][value bytes]（本机字节序，
        // 纯内存结构不落盘）。KeyOf 返回 internal key 的零拷贝视图。
        static Slice KeyOf(const char* rec) noexcept {
            uint32_t klen = 0;
            std::memcpy(&klen, rec, 4);
            return Slice(rec + 8, klen);
        }

        // 返回记录 value 的零拷贝视图（跳过 8 字节头与 key）。
        static Slice ValueOf(const char* rec) noexcept {
            uint32_t klen = 0, vlen = 0;
            std::memcpy(&klen, rec, 4);
            std::memcpy(&vlen, rec + 4, 4);
            return Slice(rec + 8 + klen, vlen);
        }

        // 按上述布局把 key/value 编码进 dest（调用方保证空间足够）。
        static void WriteRecord(char* dest, const std::string& key, const std::string& value) {
            const uint32_t klen = static_cast<uint32_t>(key.size());
            const uint32_t vlen = static_cast<uint32_t>(value.size());
            std::memcpy(dest, &klen, 4);
            std::memcpy(dest + 4, &vlen, 4);
            if (klen) std::memcpy(dest + 8, key.data(), klen);
            if (vlen) std::memcpy(dest + 8 + klen, value.data(), vlen);
        }

        // internal key 快速比较（定义见文件末尾）：长键走 AVX2 前缀比较，
        // 运行时 CPUID 分派，不可用/短键回退标量 CompareInternal。
        static int CompareInternalFast(const Slice& a, const Slice& b) noexcept;

        std::vector<std::unique_ptr<Chunk>> chunks_;   // 全部存储块；仅写者线程访问（DB::memtable_mu_ 下）
        std::atomic<size_t> size_{ 0 };                // 条目数（条）；relaxed 统计，读者可无锁读
        std::atomic<size_t> bytes_{ 0 };               // key+value 逻辑字节数；relaxed 统计
        std::atomic<size_t> memory_bytes_{ 0 };        // 实际占用（chunk 容量 + 索引指针数组字节）；relaxed

        // 功能: 把一条记录追加进 chunk，返回其稳定地址（供索引指针引用）。
        // 原理: 尾块剩余够则 bump 追加；否则新开块，容量 max(记录长, 4KiB)，
        //   兼顾超大记录与小块开销。已发布块永不改写 → 读者指针安全。
        // 线程安全: 仅写者线程（上层串行化）。
        const char* AppendRecord(const std::string& key, const std::string& value,
            MemTableWriteMetrics* metrics = nullptr) {
            const size_t need = 8 + key.size() + value.size();
            // 快路径：尾块空间足够，直接追加。
            if (!chunks_.empty()) {
                Chunk& tail = *chunks_.back();
                if (tail.used + need <= tail.cap) {
                    char* dest = tail.data.get() + tail.used;
                    WriteRecord(dest, key, value);
                    tail.used += need;
                    return dest;
                }
            }
            // 慢路径：新开块；超大记录按需扩容，普通块 4KiB。
            const size_t cap = std::max(need, static_cast<size_t>(4096));
            {
                ScopedDurationRecorder timer(metrics ? metrics->flat_chunk_allocate : nullptr, metrics != nullptr);
                chunks_.push_back(std::make_unique<Chunk>(cap));
                if (metrics) {
                    if (metrics->flat_chunk_allocations) metrics->flat_chunk_allocations->fetch_add(1, std::memory_order_relaxed);
                    if (metrics->flat_chunk_bytes) metrics->flat_chunk_bytes->fetch_add(cap, std::memory_order_relaxed);
                }
                memory_bytes_.fetch_add(cap, std::memory_order_relaxed);
            }
            Chunk& created = *chunks_.back();
            char* dest = created.data.get();
            WriteRecord(dest, key, value);
            created.used = need;
            return dest;
        }

    public:
        // 索引分片数 32（2 的幂，位与取模）：比跳表分片更细，因索引分片
        // 无锁开销，只为缩短单片 run 内二分长度与归并规模。
        static constexpr size_t kShards = 32;

        using KeyArray = std::vector<const char*>;     // 一个 run：按 internal key 升序的记录指针数组
        using RunPtr = std::shared_ptr<const KeyArray>;  // 不可变 run，快照间共享免拷贝

        // 一个分片的全部 run，下标 0 最旧、末尾最新。
        struct ShardRuns {
            std::vector<RunPtr> runs;
        };
        using ShardPtr = std::shared_ptr<const ShardRuns>;  // 不可变分片，COW 共享单位

        // 读者可见的整表索引快照：32 个分片指针；nullptr 表示该分片尚无数据。
        struct Snapshot {
            std::array<ShardPtr, kShards> shards;
        };

        // 点查结果：found 是否命中；value 值拷贝；type kValue/kDeletion；seq 命中记录序列号。
        struct Lookup {
            bool        found = false;
            std::string value;
            ValueType   type = ValueType::kValue;
            uint64_t    seq = 0;
        };

        // 构造：发布一个全空快照，保证读者任何时刻 load 都非空。
        // relaxed 即可：构造完成前对象不会被他线程看到。
        AppendOnlySimdTable() {
            published_.store(std::make_shared<const Snapshot>(), std::memory_order_relaxed);
        }

        // user key → 索引分片下标（FNV-1a 哈希位与取模）。无状态，可并发。
        static uint32_t ShardOf(const std::string& user_key) noexcept {
            // 与 MemTable 共用同一份 FNV-1a 实现。
            return HashUserKeyFNV1a(user_key.data(), user_key.size()) &
                static_cast<uint32_t>(kShards - 1);
        }

        // 功能: 写入一条记录并更新索引、发布新快照。
        // 原理: 记录追加进 chunk → 新指针成为长度 1 的 run → 二进制计数器
        //   归并维持 run 长度递减 → 拷贝当前快照、只替换本分片、release 发布。
        //   未改动分片/run 按 shared_ptr 共享，单次发布成本 O(kShards)。
        // 参数: seq 全局序列号；user_key/value 键值；type kValue/kDeletion。
        // 线程安全: 仅单写者（上层 DB::memtable_mu_ 串行化）；读者可并发 Get。
        void Add(uint64_t seq, const std::string& user_key,
            const std::string& value, ValueType type,
            MemTableWriteMetrics* metrics = nullptr) {
            std::string ikey;
            {
                ScopedDurationRecorder key_timer(
                    metrics ? metrics->key_encode : nullptr, metrics != nullptr);
                ikey = MakeInternalKey(user_key, seq, type);
            }
            const char* rec = nullptr;
            {
                ScopedDurationRecorder append_timer(
                    metrics ? metrics->flat_record_append : nullptr, metrics != nullptr);
                rec = AppendRecord(ikey, value, metrics);
            }
            const uint32_t shard = ShardOf(user_key);

            auto& runs = runs_[shard];
            size_t before_bytes = 0, after_bytes = 0;
            {
                ScopedDurationRecorder timer(
                    metrics ? metrics->flat_index_accounting : nullptr, metrics != nullptr);
                before_bytes = IndexBytesOf(runs);
            }
            {
                ScopedDurationRecorder merge_timer(
                    metrics ? metrics->flat_run_merge : nullptr, metrics != nullptr);
                runs.push_back(std::make_shared<const KeyArray>(KeyArray{ rec }));
                // 二进制计数器归并只合并年龄相邻 run，以保持序列号区间不相交。
                while (runs.size() >= 2 &&
                    runs[runs.size() - 1]->size() == runs[runs.size() - 2]->size()) {
                    const size_t merged_records =
                        runs[runs.size() - 1]->size() + runs[runs.size() - 2]->size();
                    RunPtr merged = MergeRuns(*runs[runs.size() - 2], *runs[runs.size() - 1]);
                    if (metrics && metrics->flat_run_merge_records)
                        metrics->flat_run_merge_records->fetch_add(merged_records, std::memory_order_relaxed);
                    runs.pop_back();
                    runs.pop_back();
                    runs.push_back(std::move(merged));
                }
            }
            {
                ScopedDurationRecorder timer(
                    metrics ? metrics->flat_index_accounting : nullptr, metrics != nullptr);
                after_bytes = IndexBytesOf(runs);
            }
            if (after_bytes >= before_bytes)
                memory_bytes_.fetch_add(after_bytes - before_bytes, std::memory_order_relaxed);
            else
                memory_bytes_.fetch_sub(before_bytes - after_bytes, std::memory_order_relaxed);

            // 关键: 快照发布协议——复制当前快照（浅拷贝 32 个 shared_ptr），
            // 替换本分片后 release store；读者 acquire load 拿到的是完整
            // 一致的不可变视图，写者永不改写已发布内容。
            {
                ScopedDurationRecorder publish_timer(
                    metrics ? metrics->flat_snapshot_publish : nullptr, metrics != nullptr);
                auto current = published_.load(std::memory_order_acquire);
                auto next = std::make_shared<Snapshot>(*current);
                next->shards[shard] = std::make_shared<const ShardRuns>(ShardRuns{ runs });
                published_.store(std::move(next), std::memory_order_release);
            }
            // Flat 表逻辑条数/字节镜像与前面的 chunk/index 记账分开统计。
            {
                ScopedDurationRecorder accounting_timer(
                    metrics ? metrics->flat_global_accounting : nullptr, metrics != nullptr);
                size_.fetch_add(1, std::memory_order_relaxed);
                bytes_.fetch_add(ikey.size() + value.size(), std::memory_order_relaxed);
            }
        }

        // 功能: MVCC 点查——返回 user_key 在 snapshot_seq 下可见的最新记录。
        // 原理: acquire 拿一次不可变快照（本次查找全程视图稳定）；在所属分片
        //   内从最新 run 往旧扫，每个 run 无分支二分 lower_bound(target)，
        //   第一个命中的 run 即最新版本（run 间 seq 区间不相交），立即返回。
        // 参数: user_key 用户键；snapshot_seq 读快照序列号。
        // 返回: Lookup（found=false 表示本表无可见版本）。
        // 线程安全: 无锁，可与写者并发；快照 shared_ptr 保证引用期间内存有效。
        Lookup Get(const std::string& user_key, uint64_t snapshot_seq) const {
            Lookup result;
            const std::string target = MakeInternalKey(user_key, snapshot_seq, ValueType::kValue);
            const Slice target_slice(target);
            auto snap = published_.load(std::memory_order_acquire);
            const auto& shard = snap->shards[ShardOf(user_key)];
            if (!shard) return result;  // 该分片从未写入

            // 从最新的 run 往旧扫：run 之间 sequence 区间不相交且递增，
            // 第一个含该 user key（且 seq <= snapshot）的 run 即为最新版本。
            for (size_t i = shard->runs.size(); i-- > 0;) {
                const KeyArray& keys = *shard->runs[i];
                if (keys.empty()) continue;
                const size_t idx = BranchlessLowerBound(keys, target_slice);
                if (idx >= keys.size()) continue;  // 本 run 全部 < target
                const char* best = keys[idx];
                const Slice key = KeyOf(best);
                if (key.size() < 8) continue;      // 防御：internal key 至少 8 字节 tag
                const size_t user_len = key.size() - 8;
                // lower_bound 命中的可能是别的 user key，逐字节校验。
                if (user_len != user_key.size() ||
                    std::memcmp(key.data(), user_key.data(), user_len) != 0)
                    continue;
                const uint64_t tag = DecodeFixed64BE(key.data() + user_len);  // 高 56 位 seq + 低 8 位 type
                if ((tag >> 8) > snapshot_seq) continue;  // 防御性再验快照可见性
                result.found = true;
                result.seq = tag >> 8;
                const Slice val = ValueOf(best);
                result.value.assign(val.data(), val.size());
                result.type = static_cast<ValueType>(tag & 0xFF);
                return result;
            }
            return result;
        }

        // ★ 迭代器在构造时做一次 k 路归并，把全部 run 摊平成一个有序指针数组。
        // 只有 flush / compaction 会遍历整表，一次性 O(N log R) 归并远比
        // 每步扫 32*run 数个游标便宜；遍历本身退化为线性推进。
        class Iterator {
        public:
            Iterator() = default;  // 空迭代器（Invalid）
            // 功能: 基于固定快照构造全表有序迭代器。
            // 原理: 对全部非空 run 建 min-heap（worse 反比实现最小堆），
            //   一次性 k 路归并输出到 merged_，此后 Next() 只是 ++pos_。
            explicit Iterator(std::shared_ptr<const Snapshot> snap)
                : snap_(std::move(snap)) {
                if (!snap_) return;

                // 归并游标：指向某 run 及其当前下标。
                struct Cursor {
                    const KeyArray* keys;
                    size_t          pos;
                };
                // priority_queue 默认大顶堆，反比使最小 internal key 在堆顶。
                const auto worse = [](const Cursor& a, const Cursor& b) {
                    return CompareInternalFast(KeyOf((*a.keys)[a.pos]),
                        KeyOf((*b.keys)[b.pos])) > 0;
                };
                std::priority_queue<Cursor, std::vector<Cursor>, decltype(worse)> heap(worse);
                size_t total = 0;
                // 收集所有分片的所有非空 run 作为归并输入，并统计总条数。
                for (size_t s = 0; s < kShards; ++s) {
                    const auto& shard = snap_->shards[s];
                    if (!shard) continue;
                    for (const auto& run : shard->runs) {
                        if (!run || run->empty()) continue;
                        total += run->size();
                        heap.push(Cursor{ run.get(), 0 });
                    }
                }
                merged_.reserve(total);
                // 归并循环：每步弹出全局最小指针，游标前进后回堆，
                // 直到所有 run 耗尽；结果 merged_ 为全局有序指针数组。
                while (!heap.empty()) {
                    Cursor c = heap.top();
                    heap.pop();
                    merged_.push_back((*c.keys)[c.pos]);
                    if (++c.pos < c.keys->size()) heap.push(c);
                }
                Step();
            }

            bool Valid() const noexcept { return pos_ < merged_.size(); }  // 是否还有记录
            Slice Key() const noexcept { return KeyOf(merged_[pos_]); }    // 当前 internal key（零拷贝）
            Slice Value() const noexcept { return ValueOf(merged_[pos_]); }// 当前 value（零拷贝）
            void Next() { if (Valid()) { ++pos_; Step(); } }               // 线性前进一步

        private:
            // 缓存当前记录的 key/value 视图。
            void Step() {
                if (pos_ >= merged_.size()) return;
                key_ = KeyOf(merged_[pos_]);
                value_ = ValueOf(merged_[pos_]);
            }

            std::shared_ptr<const Snapshot> snap_;  // 持有快照引用，保证迭代期间 KeyArray 索引不被释放（chunk 内存由表对象 chunks_ 保活）
            std::vector<const char*> merged_;       // 预归并的全局有序记录指针数组
            size_t pos_ = 0;                        // 当前游标下标
            Slice key_{};                           // 当前 internal key 缓存视图
            Slice value_{};                         // 当前 value 缓存视图
        };

        // 取当前发布快照创建迭代器；快照固定，后续写入不影响本次遍历。
        Iterator NewIterator() const {
            return Iterator(published_.load(std::memory_order_acquire));
        }

        size_t Size() const noexcept { return size_.load(std::memory_order_relaxed); }   // 条目数（条），relaxed
        size_t Bytes() const noexcept { return bytes_.load(std::memory_order_relaxed); } // 逻辑字节数，relaxed
        // 实际占用（字节）= chunk 容量 + 索引指针数组；relaxed 读。
        size_t MemoryUsage() const noexcept {
            return memory_bytes_.load(std::memory_order_relaxed);
        }

        // 已排序记录指针上的无分支 lower_bound。返回第一个 >= target 的下标。
        // 原理: 经典二分每步的条件跳转会因 key 分布随机而频繁分支预测失败；
        //   这里把 "向左/向右" 折叠成条件加法（cmov），消除数据依赖分支，
        //   并预取下一轮中点缓解指针追逐的 cache miss。O(log n) 步。
        // 线程安全: 纯函数，可并发（keys 为不可变 run）。
        static size_t BranchlessLowerBound(const std::vector<const char*>& keys,
            const Slice& target) {
            size_t base = 0;
            size_t n = keys.size();
            // 每轮把候选区间减半：mid 处 < target 则 base 右移 half（无分支）。
            while (n > 1) {
                const size_t half = n >> 1;
                const size_t mid = base + half;
#if defined(__GNUC__) || defined(__clang__)
                // 预取下一轮可能访问的中点记录指针（低时间局部性提示）。
                if (half > 1) __builtin_prefetch(keys[base + (half >> 1)], 0, 1);
#endif
                const int cmp = CompareInternalFast(KeyOf(keys[mid]), target);
                base += (cmp < 0) ? half : 0;
                n -= half;
            }
            // 收尾：剩最后一个元素时若仍 < target，答案在其后。
            if (n == 1 && base < keys.size() &&
                CompareInternalFast(KeyOf(keys[base]), target) < 0)
                ++base;
            return base;
        }

    private:
        // 一个分片索引占用的指针数组字节数（不含 vector/shared_ptr 元数据），
        // 用于 MemoryUsage 增量核算。
        static size_t IndexBytesOf(const std::vector<RunPtr>& runs) noexcept {
            size_t total = 0;
            for (const auto& r : runs) if (r) total += r->size() * sizeof(const char*);
            return total;
        }

        // 功能: 二路归并两个有序 run，产出新的不可变 run（只搬指针不搬记录）。
        // 原理: 等长 run 归并是二进制计数器的进位；<= 比较保证同 key 时
        //   旧 run（a，年龄更旧）元素排前，维持 internal key 全序稳定。
        // 线程安全: 仅写者线程调用；输入 run 不可变。
        static RunPtr MergeRuns(const KeyArray& a, const KeyArray& b) {
            auto out = std::make_shared<KeyArray>();
            out->reserve(a.size() + b.size());
            size_t i = 0, j = 0;
            // 归并循环：每步取两侧头部的较小者，直到一侧耗尽。
            while (i < a.size() && j < b.size()) {
                if (CompareInternalFast(KeyOf(a[i]), KeyOf(b[j])) <= 0)
                    out->push_back(a[i++]);
                else
                    out->push_back(b[j++]);
            }
            // 收尾：把未耗尽一侧的剩余指针整段接上。
            while (i < a.size()) out->push_back(a[i++]);
            while (j < b.size()) out->push_back(b[j++]);
            return RunPtr(std::move(out));
        }

        // 写者私有状态：每个分片当前的 run 列表（旧 → 新）。
        std::array<std::vector<RunPtr>, kShards> runs_;
        // 已发布索引快照。写者 release store 整体替换，读者 acquire load；
        // acquire/release 配对保证快照内容（含 chunk 记录字节）对读者可见。
        std::atomic<std::shared_ptr<const Snapshot>> published_;
    };

// 阶段 7.3：MSVC 同样启用 AVX2 键比较。GCC/Clang 用函数级 target 属性，
// MSVC 用独立编译单元 src/compare_avx2_msvc.cpp（CMake 仅对该单元开 /arch:AVX2）。
// 关键: 主库不加全局 -march//arch，SIMD 只在局部编译单元开启，配合下方
// 运行时 CPUID 探测分派，老 CPU 自动回退标量路径，保证二进制可移植。
#if (defined(__x86_64__) || defined(_M_X64)) && \
    (defined(__GNUC__) || defined(__clang__) || defined(_MSC_VER)) && \
    !defined(LSM_DISABLE_AVX2_COMPARE)
#define LSM_HAS_AVX2_COMPARE 1
#if defined(_MSC_VER)
    // MSVC：CPUID 探测与 AVX2 user key 字典序比较，实现在独立编译单元。
    bool CompareAvx2Probe() noexcept;
    int CompareUserKeysAvx2(const Slice& ua, const Slice& ub) noexcept;
#else
    __attribute__((target("avx2")))
    inline int CompareUserKeysAvx2(const Slice& ua, const Slice& ub) noexcept;
#endif
#else
#define LSM_HAS_AVX2_COMPARE 0
#endif

    // 功能: internal key 比较热点——user_key 前缀走 AVX2，尾部 seq/type 标量比。
    // 原理: 函数内 static 局部变量只初始化一次（C++11 线程安全 magic static），
    //   首次调用做 CPUID 探测，之后每次比较仅一次分支判断分派结果；
    //   前缀不等即可定序，相等才比 seq 降序 / type 降序（新值优先）。
    // 返回: <0 / 0 / >0，语义同 CompareInternal。线程安全: 纯函数，可并发。
    inline int AppendOnlySimdTable::CompareInternalFast(const Slice& a, const Slice& b) noexcept {
#if LSM_HAS_AVX2_COMPARE
        // 一次性运行时分派缓存：1=有 AVX2，0=无（老 CPU 回退下方标量路径）。
        static const int avx2 = [] {
#if defined(_MSC_VER)
            return CompareAvx2Probe() ? 1 : 0;
#else
            __builtin_cpu_init();
            return __builtin_cpu_supports("avx2") ? 1 : 0;
#endif
        }();
        // 快路径：双方至少含 8 字节 tag（保证 UserKeyOf 合法）才走 SIMD。
        if (avx2 && a.size() >= 8 && b.size() >= 8) {
            const int prefix = CompareUserKeysAvx2(UserKeyOf(a), UserKeyOf(b));
            if (prefix != 0) return prefix;
            const uint64_t sa = SeqOf(a);
            const uint64_t sb = SeqOf(b);
            if (sa != sb) return sa > sb ? -1 : 1;  // seq 降序：大 seq（新版本）排前
            const auto ta = TypeOf(a);
            const auto tb = TypeOf(b);
            if (ta != tb) return ta > tb ? -1 : 1;  // type 降序，与 CompareInternal 一致
            return 0;
        }
#endif
        // 回退：无 AVX2 / 短 key 走通用标量实现。
        return CompareInternal(a, b);
    }

#if LSM_HAS_AVX2_COMPARE && !defined(_MSC_VER)
    // 功能: user key 无符号字典序比较（AVX2 加速版）。
    // 原理: 每轮装载双方 32 字节做逐字节相等比较，movemask 得到相等位图；
    //   全 1 说明本段相等继续前进，否则第一个 0 位（ctz）即首个差异字节，
    //   按 unsigned char 差值定序——与 memcmp 语义一致。长公共前缀键
    //   一次比 32 字节，远快于逐字节标量循环。
    // 注意: target("avx2") 函数级开关，仅本函数生成 AVX2 指令；
    //   调用前必须已通过 CPUID 探测（见 CompareInternalFast）。
    __attribute__((target("avx2")))
    inline int CompareUserKeysAvx2(const Slice& ua, const Slice& ub) noexcept {
        const size_t n = ua.size() < ub.size() ? ua.size() : ub.size();
        size_t i = 0;
        // 主循环：按 32 字节段比较公共长度部分，遇差异立即返回。
        while (n - i >= 32) {
            const __m256i va = _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(ua.data() + i));
            const __m256i vb = _mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(ub.data() + i));
            const uint32_t mask = static_cast<uint32_t>(
                _mm256_movemask_epi8(_mm256_cmpeq_epi8(va, vb)));
            // 分支：位图非全 1 → 本段存在差异字节，定位并定序。
            if (mask != 0xFFFFFFFFu) {
                const int idx = LSM_CountTrailingZeros32(~mask);
                return static_cast<int>(static_cast<uint8_t>(ua.data()[i + idx])) -
                    static_cast<int>(static_cast<uint8_t>(ub.data()[i + idx]));
            }
            i += 32;
        }
        // 尾部不足 32 字节用 memcmp 收尾。
        if (i < n) {
            const int r = std::memcmp(ua.data() + i, ub.data() + i, n - i);
            if (r != 0) return r;
        }
        // 公共前缀全等：短者排前（字典序）。
        if (ua.size() < ub.size()) return -1;
        if (ua.size() > ub.size()) return 1;
        return 0;
    }
#endif

} // namespace lsm