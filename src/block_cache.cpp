// ============================================================================
// 文件: src/block_cache.cpp
// 模块: 分片 LRU Block Cache
// 职责: 缓存 SST 数据块（原始字节 + 可选 Block 句柄），命中免除磁盘 I/O 与
//       CRC 校验，是读路径延迟与读吞吐的核心组件。
//
// 设计要点:
//   - 分片降锁争用：按 CacheKey(file_number, block_offset) 的 splitmix64 哈希
//     高 num_shard_bits 位选片，每片独立 mutex + 哈希表 + LRU 链表，
//     不同片并发互不阻塞。shard_bits=8（基准口径，256 片）时热点锁争用
//     显著低于单锁；Options 默认 4（16 片），bench 设 8。
//   - LRU 维护：lru 链表头 = 最近使用，尾 = 最久未用；Lookup/Insert 命中
//     splice 到头部（O(1)），容量超限从尾部驱逐。
//   - 5.4 eager 两分支：Insert(eager=true) 同一次持锁内构造 Block 句柄返回
//     （ReadBlock 立即要用，省二次哈希+加锁）；eager=false（默认）只存原始
//     字节，Block 留待首次 Lookup 命中时惰性构造——预取可能用不上的块
//     不白付构造成本。
//   - EvictFile：SST 被 compaction 淘汰后按文件号清除其余温缓存，防止
//     死文件的块占住容量。
// 性能相关: 命中路径 = 一次哈希 + 一次分片锁；charge 含 64B/条目的元数据
//   估算开销，容量按字节计。
// 注意事项: 返回 shared_ptr<Block>，条目被驱逐后已发出的句柄仍有效
//   （引用计数保活）；Lookup 命中要改 LRU 属写操作，必须独占锁。
// ============================================================================
#include "lsm/block_cache.h"

#include <algorithm>
#include <iterator>

namespace lsm {

    // 功能: 创建 2^num_shard_bits 个分片，总容量均分到每片。
    // 参数: capacity 总容量（字节）；num_shard_bits 分片位数（8 → 256 片）。
    // 原理: 每片独立锁与独立容量上限，线程按哈希散列到不同片，锁争用
    //   随片数下降；片内超容量只驱逐本片，不影响其他片。
    // 线程安全: 构造期单线程；构造完成后 shards_ 结构不可变，可并发访问。
    // 注意: 整除截断使实际总上限略小于 capacity（每片丢余数字节）。
    ShardedLRUCache::ShardedLRUCache(size_t capacity, int num_shard_bits,
        bool use_clock_policy)
        : num_shard_bits_(num_shard_bits), use_clock_policy_(use_clock_policy) {
        size_t num_shards = 1ULL << num_shard_bits_;
        shards_.resize(num_shards);
        size_t per_shard = capacity / num_shards;  // 每片容量上限（字节）
        // 循环: 逐片分配并设定容量；片数固定，构造后不再变化。
        for (auto& s : shards_) {
            s = std::make_unique<Shard>();
            s->capacity = per_shard;
            s->clock_hand = s->lru.end();
        }
    }

    // 功能: 由 CacheKey 定位所属分片。
    // 原理: 取 splitmix64 哈希的高 num_shard_bits 位作片号——高位混合充分，
    //   相邻 block_offset 也能均匀散开，避免顺序扫描集中打同一片。
    // 线程安全: 只读 shards_ 索引，无锁可并发。
    ShardedLRUCache::Shard& ShardedLRUCache::ShardFor(const CacheKey& key) {
        uint64_t h = CacheKeyHash{}(key);
        // 分支: bits==0 时退化为单片（等价全局单锁缓存）。
        size_t idx = num_shard_bits_ == 0 ? 0 : h >> (64 - num_shard_bits_);
        return *shards_[idx];
    }

    // 功能: 查缓存；命中返回 Block 句柄并把条目提升为最近使用，未命中返回 nullptr。
    // 原理: 惰性构造在此兑现——eager=false 插入的条目只有 raw data，首次
    //   Lookup 命中才构造 Block（O(1) 解析重启点元数据 + 一次数据拷贝），
    //   保证「只灌缓存、从未被读」的预取块不付构造成本。
    // 参数: key (file_number, block_offset)。返回: 共享 Block 句柄；
    //   引用计数保活，条目随后被驱逐也不影响已发出的句柄。
    // 线程安全: 持分片独占锁——命中要 splice LRU（写操作），不能用共享锁。
    std::shared_ptr<Block> ShardedLRUCache::Lookup(const CacheKey& key) {
        Shard& s = ShardFor(key);
        if (use_clock_policy_) {
            // CLOCK 命中只置位，不修改链表；共享锁允许同片并发读者并行查表。
            // 惰性预取条目没有 Block 时，释放共享锁后再升级为独占锁构造。
            {
                std::shared_lock lk(s.mu);
                auto it = s.table.find(key);
                if (it == s.table.end()) return nullptr;
                it->second.referenced.store(true, std::memory_order_relaxed);
                if (it->second.block) return it->second.block;
            }
            std::unique_lock lk(s.mu);
            auto it = s.table.find(key);
            if (it == s.table.end()) return nullptr;
            it->second.referenced.store(true, std::memory_order_relaxed);
            if (!it->second.block)
                it->second.block = std::make_shared<Block>(it->second.data);
            return it->second.block;
        }

        // LRU 精确 recency 需要命中时移动链表，因此保持独占锁路径。
        std::unique_lock lk(s.mu);
        auto it = s.table.find(key);
        if (it == s.table.end()) return nullptr;
        if (!it->second.block)
            it->second.block = std::make_shared<Block>(it->second.data);
        s.lru.splice(s.lru.begin(), s.lru, it->second.lru_pos);
        return it->second.block;
    }

    // 功能: 插入/覆盖一个块条目；容量不足先从 LRU 尾部驱逐，仍放不下则拒收。
    // 原理: 5.4 eager 两分支——
    //   eager=true（ReadBlock 路径）：同一次持锁内构造 Block 并返回句柄，
    //     等价于旧 Insert(reset)+Lookup(惰性构造)，省一次哈希与一次加锁；
    //   eager=false（预取路径，默认）：只存原始字节。覆盖分支 reset 旧句柄
    //     （数据已换，旧 Block 解析结果作废）；新插分支干脆不构造。
    //     预取的块可能永远不被读，避免无用的 Block 构造（含整块拷贝）。
    // 参数: key 缓存键；block_data 块字节（不含 trailer，move 接管）；
    //   eager 是否立即构造句柄。
    // 返回: eager=true 返回新句柄；eager=false 返回 nullptr（成功但无句柄）；
    //   单块超过片容量也返回 nullptr，调用方需自行兜底构造。
    // 线程安全: 持分片独占锁；容量记账 charge 受同锁保护。
    std::shared_ptr<Block> ShardedLRUCache::Insert(const CacheKey& key,
        std::string block_data, bool eager) {
        Shard& s = ShardFor(key);
        // charge: 本条目记账字节数 = 数据 + 64B 元数据估算（表节点/链表节点/句柄）。
        size_t charge = block_data.size() + 64;

        std::unique_lock lk(s.mu);

        auto it = s.table.find(key);
        // 分支: 已存在同 key 条目 → 原地覆盖（并发读同一块时后写者胜），
        // 不占新 LRU 节点，只更新数据、记账并提升到最近使用。
        if (it != s.table.end()) {
            s.charge -= it->second.charge;
            s.charge += charge;
            it->second.data = std::move(block_data);
            it->second.charge = charge;
            if (eager) {
                // 5.4：调用方立即要读该块时，同一次持锁内构造 Block 并返回，
                // 等价于原 Insert(reset) + Lookup(惰性构造)，省一次哈希/加锁。
                it->second.block = std::make_shared<Block>(it->second.data);
            }
            else {
                // 惰性：仅更新 raw data，Block 留待首次 Lookup 命中时构造。
                it->second.block.reset();
            }
            // CLOCK: replacement is a new residency event. Only eager inserts are
            // immediately consumed by a caller; lazy prefetch remains unreferenced.
            it->second.referenced.store(eager, std::memory_order_relaxed);
            if (!use_clock_policy_)
                s.lru.splice(s.lru.begin(), s.lru, it->second.lru_pos);
            return it->second.block;
        }

        // 循环: 腾容量——从 LRU 尾部（最久未用）逐个驱逐，直到放得下或链表空。
        // 终止条件: 容量足够或无条目可驱逐。已发出的 shared_ptr 句柄不受影响。
        while (s.charge + charge > s.capacity && !s.lru.empty()) {
            if (!use_clock_policy_) {
                CacheKey victim = s.lru.back();
                s.lru.pop_back();
                auto vit = s.table.find(victim);
                if (vit != s.table.end()) {
                    s.charge -= vit->second.charge;
                    s.table.erase(vit);
                }
                continue;
            }

            // CLOCK second-chance: 最近被 Lookup 的条目先清除引用位并跳过；
            // 再次扫描仍未被访问的条目才会被驱逐。所有操作受本片独占锁保护。
            auto victim_pos = s.clock_hand;
            if (victim_pos == s.lru.end()) victim_pos = s.lru.begin();
            auto next_pos = std::next(victim_pos);
            if (next_pos == s.lru.end()) next_pos = s.lru.begin();
            auto vit = s.table.find(*victim_pos);
            if (vit == s.table.end()) {
                s.lru.erase(victim_pos);
                s.clock_hand = s.lru.empty() ? s.lru.end() : next_pos;
                continue;
            }
            if (vit->second.referenced.exchange(false, std::memory_order_relaxed)) {
                s.clock_hand = next_pos;
                continue;
            }
            s.charge -= vit->second.charge;
            s.table.erase(vit);
            s.lru.erase(victim_pos);
            s.clock_hand = s.lru.empty() ? s.lru.end() : next_pos;
        }

        // 分支: 单块本身超过片容量 → 拒收（返回 nullptr），调用方自建 Block。
        if (charge > s.capacity) return nullptr;

        // 新插分支: eager=false 时不构造 Block（e.block 保持空），
        // 留待首次 Lookup 命中时惰性构造——预取块可能用不上。
        s.lru.push_front(key);
        if (use_clock_policy_ && s.clock_hand == s.lru.end())
            s.clock_hand = s.lru.begin();
        Entry e;
        e.data = std::move(block_data);
        // A synchronously consumed block gets a second chance; a lazy prefetch does not.
        e.referenced.store(eager, std::memory_order_relaxed);
        if (eager) e.block = std::make_shared<Block>(e.data);
        e.charge = charge;
        e.lru_pos = s.lru.begin();  // 记住链表节点位置，供 O(1) splice/erase
        s.charge += charge;
        auto res = s.table.emplace(key, std::move(e));
        return res.first->second.block;
    }

    // 功能: 驱逐指定 SST 文件的全部缓存块（文件被 compaction 淘汰后调用）。
    // 原理: 缓存键含 file_number，但无法按前缀索引，只能逐片线性过滤 LRU；
    //   死文件的块若不主动清除，会一直占容量直到自然 LRU 淘汰，挤掉活文件。
    // 参数: file_number 目标 SST 文件号。返回: 无。
    // 线程安全: 逐片短暂持独占锁，片间不互斥；已发出的 Block 句柄仍有效。
    // 注意: O(总条目数) 操作，只在文件退役时调用，不在读热点路径上。
    void ShardedLRUCache::EvictFile(uint64_t file_number) {
        // 循环: 遍历所有分片（块可能散列到任意片），逐片加锁清理。
        for (auto& s : shards_) {
            std::unique_lock lk(s->mu);
            auto it = s->lru.begin();
            // 循环: 沿 LRU 链表过滤本片中属于该文件的节点；erase 返回下一
            // 迭代器保证不失效，扫到链表尾终止。
            while (it != s->lru.end()) {
                // 分支: 命中目标文件 → 同步删哈希表条目、回退记账、删 LRU 节点。
                if (it->file_number == file_number) {
                    auto erase_pos = it++;
                    auto tit = s->table.find(*erase_pos);
                    if (tit != s->table.end()) {
                        s->charge -= tit->second.charge;
                        s->table.erase(tit);
                    }
                    if (use_clock_policy_ && s->clock_hand == erase_pos) {
                        if (it == s->lru.end() && !s->lru.empty())
                            s->clock_hand = s->lru.begin();
                        else
                            s->clock_hand = it;
                    }
                    s->lru.erase(erase_pos);
                    if (s->lru.empty()) s->clock_hand = s->lru.end();
                }
                else {
                    ++it;  // 非目标文件的条目保留
                }
            }
        }
    }

    // 功能: 汇总所有分片当前记账字节数（诊断/指标用，近似瞬时值）。
    // 线程安全: 逐片共享锁只读；片间无全局一致性快照，结果为弱一致总和。
    size_t ShardedLRUCache::TotalCharge() const {
        size_t total = 0;
        // 循环: 逐片加共享锁累加 charge；不修改任何状态。
        for (auto& s : shards_) {
            std::shared_lock lk(s->mu);
            total += s->charge;
        }
        return total;
    }

} // namespace lsm