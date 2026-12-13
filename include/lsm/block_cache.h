// ============================================================================
// 文件: include/lsm/block_cache.h
// 模块: 分片 LRU 数据块缓存（ShardedLRUCache）
// 职责: 以 (file_number, block_offset) 为键缓存 SST 数据块，消除重复磁盘读，
//   是读路径命中延迟与读放大控制的核心组件。
//
// 设计要点:
//   - 分片降锁争用: 按 key 哈希取高 num_shard_bits 位选分片（1<<bits 个分片），
//     每片独立 mutex + LRU 链表 + 哈希表；多线程读不同分片互不阻塞。
//     构造默认 bits=4（16 片），基准测试配置 block_cache_shard_bits=8（256 片）。
//   - Insert 的 eager 参数（5.4）: true=同一次持锁内构造 Block 句柄并返回，
//     ReadBlock 立即要用，省一次 Insert-then-Lookup 的二次哈希/加锁；
//     false（默认）=惰性只存原始字节，Block 留待首次 Lookup 命中才构造，
//     供预取路径使用，避免对从未被读的块白白构造（含整块拷贝）浪费 CPU。
//   - 引用计数: 返回 shared_ptr<Block>，持有期间条目即使被逐出哈希表，
//     Block 对象也因引用存活，读取安全。
// 性能相关: 命中即免一次磁盘 I/O + crc 校验 + 块解析；分片数决定并发扩展性。
// 注意事项: 容量按分片均分，单条 charge = 字节数 + 64（元数据开销估算）；
//   超过单片容量的条目直接拒收（Insert 返回 nullptr），调用方自行兜底。
// ============================================================================
#pragma once
#include <atomic>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include "lsm/block.h"
#include "lsm/slice.h"

namespace lsm {

    // ============================================================================
    // ShardedLRUCache：分片 LRU Block Cache
    //
    // 设计对标：
    //   - LevelDB ShardedLRUCache：16 路分片，每片独立 LRU + 哈希表[reference:3]
    //   - RocksDB LRUCache：num_shard_bits 可配置，默认根据容量选择[reference:4]
    //   - 64 路分片 + splitmix64 哈希可达到 ~18ns 并发访问[reference:5]
    //
    // 关键设计：
    //   - CacheKey = (file_number, block_offset)，16 字节定长，哈希极快
    //   - 每个分片独立 mutex，多线程读不同分片互不阻塞
    //   - 引用计数：Lookup 返回的 Block 在 Unref 之前不会被驱逐
    //   - 容量满时从 LRU 尾部驱逐，严格上限可选
    // ============================================================================

    // 线程安全: 所有公开方法内部按分片加锁，可多线程并发调用。
    class ShardedLRUCache { // legacy name; supports LRU and experimental CLOCK policies
    public:
        // 缓存键：16 字节定长 POD，比较与哈希都极快（无字符串）。
        struct CacheKey {
            uint64_t file_number = 0;    // SST 文件号（全库唯一）
            uint64_t block_offset = 0;   // 块在文件内的偏移（字节）

            bool operator==(const CacheKey& o) const {
                return file_number == o.file_number &&
                    block_offset == o.block_offset;
            }
        };

        // splitmix64 风格混合哈希：把 (file_number, block_offset) 充分打散，
        // 保证分片选择（取高 bits 位）与哈希桶分布均匀。纯函数，可并发。
        struct CacheKeyHash {
            size_t operator()(const CacheKey& k) const noexcept {
                uint64_t x = k.file_number * 0x9E3779B97F4A7C15ULL + k.block_offset;
                x ^= x >> 30; x *= 0xBF58476D1CE4E5B9ULL;
                x ^= x >> 27; x *= 0x94D049BB133111EBULL;
                x ^= x >> 31;
                return static_cast<size_t>(x);
            }
        };

        // 功能: 建 1<<num_shard_bits 个分片，总容量按分片均分。
        // 参数: capacity 总容量（字节）；num_shard_bits 分片位数（默认 4=16 片，
        //   0 表示单片）。分片越多锁争用越低，但每片容量越小、命中率可能下降。
        explicit ShardedLRUCache(size_t capacity, int num_shard_bits = 4,
            bool use_clock_policy = false);

        // 功能: 查缓存；命中则把条目移到 LRU 头部（保活）并返回 Block 句柄，
        //   未命中返回 nullptr。
        // 原理: 惰性构造——条目只存 raw data 时，首次命中才构造 Block 并缓存
        //   在条目内，后续命中直接复用。命中要改 LRU 链表，故持独占锁。
        // 线程安全: 内部持对应分片 unique_lock，可并发调用。
        std::shared_ptr<Block> Lookup(const CacheKey& key);
        // 功能: 插入/覆盖一个块（原始字节，不含 trailer），置于 LRU 头部；
        //   容量不足时先从 LRU 尾部驱逐旧条目腾空间。
        // 5.4：Insert 可选在同一次持锁内构造 Block 并返回句柄（eager=true），
        // 消除调用方 Insert-then-Lookup 的二次哈希与二次加锁。
        // eager=false（默认）恢复改造前的惰性语义：仅存 raw data，Block 留待
        // 首次 Lookup 命中时构造——预取等"只灌缓存、未必真读"的路径必须用此模式，
        // 否则会对从未被读的块白白构造 Block（含整块拷贝），拖慢后台 flush/compaction。
        // 条目因超容量被拒收时返回 nullptr，调用方自行兜底。
        // 参数: block_data 块体字节（按值传入并 move 进条目）；charge 记为
        //   字节数 + 64（元数据开销估算）。返回: eager=true 时为 Block 句柄，
        //   惰性模式成功入缓也返回 nullptr（句柄留待 Lookup 构造）。
        // 线程安全: 内部持对应分片 unique_lock，可并发调用。
        std::shared_ptr<Block> Insert(const CacheKey& key, std::string block_data,
            bool eager = false);
        // 功能: 逐分片清除指定文件号的全部缓存块（文件被 compaction 淘汰后调用）。
        // 线程安全: 逐片加独占锁；已发出的 shared_ptr<Block> 不受影响，仍可安全读。
        void EvictFile(uint64_t file_number);
        // 功能: 汇总各分片当前占用（字节，含 +64/条 的估算开销）。
        // 线程安全: 逐片加 shared_lock；片间非原子快照，结果为近似值，仅用于观测。
        size_t TotalCharge() const;

    private:
        // 哈希表中的一条缓存记录；所有字段受所在分片 mu 保护。
        struct Entry {
            std::string data;                  // 块原始字节（不含 trailer）
            size_t charge = 0;                 // 记账占用（字节）= data.size()+64
            std::shared_ptr<Block> block;      // 已构造的 Block；惰性模式下为空
            std::list<CacheKey>::iterator lru_pos;  // LRU 模式的 O(1) 位置
            std::atomic<bool> referenced{false};   // CLOCK 命中第二次机会位

            Entry() = default;
            Entry(const Entry&) = delete;
            Entry& operator=(const Entry&) = delete;
            Entry(Entry&& other) noexcept
                : data(std::move(other.data)), charge(other.charge),
                  block(std::move(other.block)), lru_pos(other.lru_pos),
                  referenced(other.referenced.load(std::memory_order_relaxed)) {}
            Entry& operator=(Entry&& other) noexcept {
                if (this != &other) {
                    data = std::move(other.data);
                    charge = other.charge;
                    block = std::move(other.block);
                    lru_pos = other.lru_pos;
                    referenced.store(other.referenced.load(std::memory_order_relaxed),
                        std::memory_order_relaxed);
                }
                return *this;
            }
        };

        struct Shard {
            // ★ 实际加锁：Lookup / Insert / EvictFile 都用 unique_lock
            //   —— Lookup 命中后要把条目移到 LRU 头部，属于写操作，
            //   不能用 shared_lock。只有只读的 TotalCharge 用 shared_lock。
            //   类型保留 shared_mutex 以便将来引入真正的只读快路径。
            mutable std::shared_mutex mu;
            std::list<CacheKey> lru;     // LRU 次序或 CLOCK 环；受 mu 保护
            std::list<CacheKey>::iterator clock_hand; // CLOCK 下次扫描位置；受 mu 保护
            std::unordered_map<CacheKey, Entry, CacheKeyHash> table;  // 键→条目；受 mu 保护
            size_t charge = 0;           // 本片当前占用（字节，含估算开销）；受 mu 保护
            size_t capacity = 0;         // 本片容量上限（字节）= 总容量/分片数；构造后不变
        };

        // 功能: 哈希取高 num_shard_bits 位定位分片（bits=0 时固定 0 号片）。
        // 原理: 用哈希高位而非低位选片，与哈希桶用的位分离，分布更均匀。
        // 线程安全: 只读 shards_（构造后不变），无锁可并发。
        Shard& ShardFor(const CacheKey& key);

        std::vector<std::unique_ptr<Shard>> shards_;  // 1<<bits 个分片；构造后数量不变
        int num_shard_bits_;                          // 分片位数；构造后不变
        bool use_clock_policy_ = false;                // true: CLOCK second-chance；false: exact LRU
    };

} // namespace lsm