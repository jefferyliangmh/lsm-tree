// ============================================================================
// 文件: include/lsm/skiplist.h
// 模块: memtable 底层有序结构（跳表）
// 职责: 提供按 Comparator 排序的内存有序表，支撑 memtable 的写入、点查与迭代。
//
// 设计要点:
//   - RocksDB InlineSkipList 风格紧凑节点：头 + next 数组 + key + value 单次
//     Arena 分配，无逐节点 malloc。
//   - 写者由上层 MemTable 的分片锁 shard_mu_[shard] 串行化；不同 key 哈希到
//     不同分片跳表，写路径基本无锁竞争（实测 memtable_lock 争用恒 0）。
//     注意：这不是 CAS 无锁写，并发契约详见下方类注释。
//   - 读者无锁：next 指针 release 发布 / acquire 读取，读写可并发。
// 性能相关: 查找/插入期望 O(log n)（层高几何分布、分支因子 4）；紧凑布局
//   提升缓存命中；Slice 接口避免 std::string 隐式拷贝；查找从当前表高下降。
// 注意事项: rng_state_ 非线程安全，依赖分片锁；Arena 生命周期必须覆盖本表；
//   节点内容一经发布不可变（仅 next 指针可被写者更新），保证无锁读安全。
// ============================================================================
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include "lsm/arena.h"
#include "lsm/metrics.h"
#include "lsm/slice.h"

namespace lsm {

    // ============================================================================
    // 跳表，采用 RocksDB InlineSkipList 风格的紧凑节点布局
    //
    // ★ 并发契约（不要误读为"无锁写入"）：
    //   - 写入不是 CAS 无锁的。Insert 用普通 store 链接节点，由
    //     MemTable::shard_mu_[shard] 串行化同一分片的写者。
    //   - 读取是无锁的。next 指针以 release/acquire 发布，读者可以与写者
    //     并发遍历，只看到已发布的节点。
    //   - rng_state_（xorshift）不是线程安全的，同样依赖分片锁保护。
    //   真正的 CAS 无锁写入需要同时改造链接顺序、max_height_ 更新与随机
    //   高度生成，属于独立的可证伪实验，不在当前实现范围内。
    //
    // 节点内存布局（单次 Arena 分配，连续）：
    //   [Node 头: height, key_size, value_size, padding] (16 字节，16 字节对齐)
    //   ★ 头必须是 16 字节且节点按 16 对齐：next 数组是 8 字节 atomic 指针，
    //     若只有 4 字节对齐，指针可能跨缓存行，x64 普通 mov 读写跨行不保证
    //     原子，release/acquire 会撕裂出半新半旧的野指针（soak 实测段错误）。
    //   [std::atomic<Node*> next[0]]                    (8 字节)
    //   [std::atomic<Node*> next[1]]                    (8 字节)
    //   ...
    //   [std::atomic<Node*> next[height-1]]
    //   [key bytes]                                     (key_size 字节)
    //   [value bytes]                                   (value_size 字节)
    //
    // 优势：
    //   1. 一次分配（头 + next 数组 + key + value），无额外堆分配
    //   2. next[0] 和 key 在相邻内存，缓存行命中率高
    //   3. 变长存储，无 std::string 的 SSO/堆分配开销
    //   4. release/acquire 内存序保证节点内容对无锁读者可见
    //
    // Iterator 接口变化：
    //   - 旧: const std::string& key() / value()
    //   - 新: Slice Key() / Value()
    //   减少一次 const char* → std::string 的隐式转换
    // ============================================================================
    template <typename Comparator>
    class SkipList {
    public:
        // 最大层高，沿用 LevelDB/RocksDB 默认值 12：配合分支因子 4，
        // 期望可高效索引约 4^12 ≈ 1600 万条记录；超过后高层不再细分。
        static constexpr int kMaxHeight = 12;
        // 分支因子：每升一层的概率为 1/4（几何分布），期望层高 O(log4 n)，
        // 查找/插入的期望比较次数为 O(log n)。
        static constexpr int kBranching = 4;

        // 功能: 构造空跳表，预建 kMaxHeight 层的哨兵头节点（key/value 为空）。
        // 参数: cmp 键比较器；arena 节点内存来源（生命周期须覆盖本表）。
        // 线程安全: 构造期单线程。层高用 xorshift 种子 0x9e3779b9，可复现，
        //   且只影响内存结构，不进入 SST/WAL 字节。
        SkipList(Comparator cmp, Arena* arena)
            : cmp_(cmp), arena_(arena), rng_state_(0x9e3779b9u) {
            head_ = NewNode(Slice{}, Slice{}, kMaxHeight);
        }

        // ========================================================================
        // 紧凑节点：所有数据从 Arena 单次分配，通过静态方法访问
        // ========================================================================
        struct Node {
            int      height;      // 本节点层高（1..kMaxHeight），决定 next 数组长度
            uint32_t key_size;    // key 字节数（internal key，含 8 字节 seq/type 尾部）
            uint32_t value_size;  // value 字节数
            uint32_t padding_;    // 填充：把头补齐到 16 字节，使 next 数组 8 字节
                                  // 对齐（配合 NewNode 的 16 字节分配对齐，杜绝
                                  // 跨缓存行撕裂读）；NewNode 中显式初始化为 0。

            // next 数组紧跟 Node 头之后（同一块 Arena 内存），按实际 height 变长。
            // 两个重载返回可写/只读的 atomic 指针数组首地址；合法性依赖
            // NewNode 中已用 placement new 就地构造 atomic 对象。
            std::atomic<Node*>* NextArray() noexcept {
                return reinterpret_cast<std::atomic<Node*>*>(
                    reinterpret_cast<char*>(this) + sizeof(Node));
            }
            const std::atomic<Node*>* NextArray() const noexcept {
                return reinterpret_cast<const std::atomic<Node*>*>(
                    reinterpret_cast<const char*>(this) + sizeof(Node));
            }

            // 第 level 层的后继指针引用。写者用 release store 发布新后继，
            // 读者用 acquire load 读取，保证节点内容先行可见（无锁读协议核心）。
            std::atomic<Node*>& Next(int level) noexcept {
                return NextArray()[level];
            }
            const std::atomic<Node*>& Next(int level) const noexcept {
                return NextArray()[level];
            }

            // key 字节起点 = next 数组末尾（Node 头 + height 个指针之后）。
            const char* KeyData() const noexcept {
                return reinterpret_cast<const char*>(NextArray()) +
                    sizeof(std::atomic<Node*>) * height;
            }
            // value 字节起点 = key 末尾。
            const char* ValueData() const noexcept {
                return KeyData() + key_size;
            }

            // 零拷贝 Slice 视图，指向节点内联存储（节点内容发布后不可变，读安全）。
            Slice Key()   const noexcept { return Slice(KeyData(), key_size); }
            Slice Value() const noexcept { return Slice(ValueData(), value_size); }
        };

        // ========================================================================
        // 插入：由 MemTable::shard_mu_[shard] 串行化（不是 DB::memtable_mu_，
        // 也不是 CAS 无锁）。release store 保证节点内容对无锁读者可见。
        // ========================================================================
        // 功能: 插入一条 key/value（允许重复 key，由上层 seq 保证唯一序）。
        // 原理: 从当前表高往下定位前驱（空层不走），再按随机层高链接。
        //   期望 O(log n)。查找用 acquire，与并发无锁读者一致。
        // 参数: key/value 只在本函数内使用，NewNode 会把字节拷进 Arena。
        // 线程安全: 同一分片内由 shard_mu_ 串行化；不同分片可并行。
        void Insert(const Slice& key, const Slice& value,
            MemTableWriteMetrics* metrics = nullptr) {
            Node* prev[kMaxHeight];
            Node* x = head_;
            uint64_t search_steps = 0;
            uint64_t comparisons = 0;
            const int cur_height = max_height_.load(std::memory_order_relaxed);
            // 查找阶段单独计时；比较/步进先在栈上累加，再一次性写原子。
            {
                ScopedDurationRecorder search_timer(
                    metrics ? metrics->skiplist_search : nullptr, metrics != nullptr);
                for (int i = cur_height - 1; i >= 0; --i) {
                    ++search_steps;
                    Node* nx = x->Next(i).load(std::memory_order_acquire);
                    while (nx) {
                        ++comparisons;
                        if (cmp_(nx->Key(), key) >= 0) break;
                        x = nx;
                        ++search_steps;
                        nx = x->Next(i).load(std::memory_order_acquire);
                    }
                    prev[i] = x;
                }
            }
            if (metrics) {
                if (metrics->skiplist_search_steps)
                    metrics->skiplist_search_steps->fetch_add(search_steps, std::memory_order_relaxed);
                if (metrics->skiplist_comparisons)
                    metrics->skiplist_comparisons->fetch_add(comparisons, std::memory_order_relaxed);
            }

            int height = 1;
            {
                ScopedDurationRecorder timer(metrics ? metrics->skiplist_random_height : nullptr, metrics != nullptr);
                height = RandomHeight();
            }
            // 分支：新节点比当前表更高时，超出层的前驱就是头节点。
            // 表高要在节点链接完成之后再用 release 发布。若先抬高表高，
            // 读者 acquire 到新高度时更高层的 next 可能还没 release，
            // 无锁读会沿未发布的指针走。
            if (height > cur_height) {
                for (int i = cur_height; i < height; ++i) prev[i] = head_;
            }

            Node* nn = nullptr;
            {
                ScopedDurationRecorder node_timer(
                    metrics ? metrics->skiplist_node_create : nullptr, metrics != nullptr);
                nn = NewNode(key, value, height, metrics);
            }
            // next 指针链接/发布是独立阶段，不与节点分配、查找计时重叠。
            {
                ScopedDurationRecorder link_timer(
                    metrics ? metrics->skiplist_node_link : nullptr, metrics != nullptr);
                for (int i = 0; i < height; ++i) {
                    nn->Next(i).store(prev[i]->Next(i).load(std::memory_order_relaxed),
                        std::memory_order_relaxed);
                    prev[i]->Next(i).store(nn, std::memory_order_release);
                }
                if (height > cur_height)
                    max_height_.store(height, std::memory_order_release);
            }
            // 统计计数 relaxed：仅用于容量/轮转判断，允许瞬时近似值。
            {
                ScopedDurationRecorder timer(metrics ? metrics->skiplist_accounting : nullptr, metrics != nullptr);
                size_.fetch_add(1, std::memory_order_relaxed);
                bytes_.fetch_add(key.size() + value.size(), std::memory_order_relaxed);
            }
        }

        // 功能: 找到第一个 key >= target 的节点（Greater-or-Equal 查找）。
        // 原理: 与 Insert 相同的逐层下降定位，期望 O(log n)；末层后继即答案。
        //   MemTable::Get 用 (user_key, snapshot_seq) 构造 target，借助
        //   "user_key 升序 + seq 降序" 排序直接命中可见的最新版本。
        // 参数: target 待查 internal key。返回: 命中节点指针；无则 nullptr。
        // 线程安全: 无锁，可与写者并发（acquire load 只见已发布节点）。
        const Node* FindGE(const Slice& target) const {
            Node* x = head_;
            // 从已发布表高开始。acquire 与 Insert 抬高表高的 release 配对：
            // 看到新高度时，对应层的 next 已经 release 发布。看到偏小的表高
            // 只会少走捷径，第 0 层仍能找到。
            int height = max_height_.load(std::memory_order_acquire);
            if (height < 1) height = 1;
            if (height > kMaxHeight) height = kMaxHeight;
            for (int i = height - 1; i >= 0; --i) {
                Node* nx = x->Next(i).load(std::memory_order_acquire);
                while (nx && cmp_(nx->Key(), target) < 0) {
                    x = nx;
                    nx = x->Next(i).load(std::memory_order_acquire);
                }
                if (i == 0) {
                    // 返回刚才实际与 target 比较过的后继节点。
                    // 此处重新加载 x->Next(0) 是错误的：并发写者可能在
                    // 完成比较之后、重新加载之前插入一个新的前驱，
                    // 导致 FindGE 返回 key < target，并使 MemTable::Get
                    // 对已发布的 key 误报 NotFound。
                    return nx;
                }
            }
            return nullptr;
        }

        // 条目数（条），relaxed 读，瞬时近似值。
        size_t Size()  const noexcept { return size_.load(std::memory_order_relaxed); }
        // 已存 key+value 逻辑字节数（不含节点头/指针开销），relaxed 读。
        size_t Bytes() const noexcept { return bytes_.load(std::memory_order_relaxed); }

        // 第 0 层顺序迭代器：从首节点起沿 next[0] 链表前进，输出天然有序。
        // 线程安全: 无锁（acquire load），迭代期间可见构造后新插入的节点；
        //   已发布节点内容不可变，故 Key()/Value() 的 Slice 始终有效。
        class Iterator {
        public:
            // 空迭代器（Invalid 状态）。
            Iterator() noexcept : node_(nullptr) {}
            // 定位到表内最小 key；l 为空或表空则得到 Invalid 迭代器。
            explicit Iterator(const SkipList* l)
                : node_(l ? l->head_->Next(0).load(std::memory_order_acquire) : nullptr) {
            }
            bool Valid() const noexcept { return node_ != nullptr; }  // 是否指向有效节点
            Slice Key()   const noexcept { return node_->Key(); }     // 当前 internal key（零拷贝）
            Slice Value() const noexcept { return node_->Value(); }   // 当前 value（零拷贝）
            // 前进一步；到表尾后变为 Invalid。
            void Next() { if (node_) node_ = node_->Next(0).load(std::memory_order_acquire); }
        private:
            Node* node_;  // 当前节点；nullptr 表示迭代结束。仅迭代器持有线程访问。
        };
        // 创建指向表首的迭代器；无锁，可并发调用。
        Iterator NewIterator() const { return Iterator(this); }

    private:
        // 功能: 在 Arena 上一次性分配并就地构造完整节点（头 + next 数组 + key + value）。
        // 原理: bump-pointer 分配代替逐节点 malloc；连续布局使 next[0] 与 key
        //   相邻，缓存友好。此时节点尚未链接进表，普通写即可；发布由 Insert
        //   的 release store 完成。
        // 参数: key/value 待存内容；height 本节点层高。返回: 新节点指针。
        // 线程安全: 依赖调用方持有分片锁（Arena 本身非线程安全）。
        Node* NewNode(const Slice& key, const Slice& value, int height,
            MemTableWriteMetrics* metrics = nullptr) {
            size_t next_arr_size = sizeof(std::atomic<Node*>) * height;
            size_t total = sizeof(Node) + next_arr_size + key.size() + value.size();
            // ★ 必须按 16 字节对齐（不是 alignof(Node)=4）：头已补齐到 16 字节，
            //   16 对齐的节点基址 + 16 字节头 ⇒ next 数组天然 8 字节对齐，
            //   8 字节 atomic 指针读写不跨缓存行，release/acquire 不会撕裂。
            //   历史教训：4 字节对齐时 next 槽可落在缓存行边界（addr%64==60），
            //   无锁读者拼出半新半旧指针导致段错误（lsm_soak 60s 档实测捕获）。
            char* buf = arena_->AllocateAligned(total, 16, metrics);
            if (metrics) {
                if (metrics->skiplist_node_allocations)
                    metrics->skiplist_node_allocations->fetch_add(1, std::memory_order_relaxed);
                if (metrics->skiplist_node_bytes)
                    metrics->skiplist_node_bytes->fetch_add(total, std::memory_order_relaxed);
            }

            // padding_ 显式置 0：聚合初始化本就会值初始化补齐字段，但 GCC
            // -Wmissing-field-initializers 会告警；显式写出消除告警且语义不变。
            Node* node = nullptr;
            {
                ScopedDurationRecorder timer(metrics ? metrics->skiplist_node_initialize : nullptr, metrics != nullptr);
                node = new (buf) Node{ height, static_cast<uint32_t>(key.size()),
                    static_cast<uint32_t>(value.size()), 0u };
                auto* next = reinterpret_cast<std::atomic<Node*>*>(buf + sizeof(Node));
                for (int i = 0; i < height; ++i) new (&next[i]) std::atomic<Node*>(nullptr);
            }
            {
                ScopedDurationRecorder timer(metrics ? metrics->skiplist_node_copy : nullptr, metrics != nullptr);
                char* key_dst = buf + sizeof(Node) + next_arr_size;
                if (key.size() > 0) std::memcpy(key_dst, key.data(), key.size());
                char* value_dst = key_dst + key.size();
                if (value.size() > 0) std::memcpy(value_dst, value.data(), value.size());
            }

            return node;
        }

        // 功能: 生成新节点随机层高。
        // 原理: xorshift 比 mt19937 轻一个数量级，几何分布仍是每层 1/4
        //   晋升（低 2 位为 0）。层高只存在于内存节点，不进入磁盘格式。
        // 线程安全: rng_state_ 非线程安全，由分片锁保护。
        int RandomHeight() {
            uint32_t x = rng_state_;
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            if (x == 0) x = 0x9e3779b9u;
            rng_state_ = x;
            int h = 1;
            while (h < kMaxHeight && (x & static_cast<uint32_t>(kBranching - 1)) == 0) {
                ++h;
                x >>= 2;
            }
            return h;
        }

        Node* head_;                            // 哨兵头节点（kMaxHeight 层），构造后不变
        std::atomic<int>    max_height_{ 1 };   // 当前表高；链接完成后 release 发布，读者 acquire
        std::atomic<size_t> size_{ 0 };         // 条目数（条）；relaxed 统计，可无锁读
        std::atomic<size_t> bytes_{ 0 };        // key+value 逻辑字节数；relaxed 统计
        Comparator cmp_;                        // 键比较器（internal key 序），只读
        Arena* arena_;                          // 节点内存来源；非线程安全，靠分片锁串行化
        uint32_t rng_state_;                    // 层高随机源；非线程安全，靠分片锁保护
    };

} // namespace lsm