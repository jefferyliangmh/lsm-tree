// ============================================================================
// 文件: include/lsm/arena.h
// 模块: 内存分配器（Arena）
// 职责: 为 memtable 跳表节点等大量小对象提供 bump-pointer 批量分配与整体回收。
//
// 设计要点:
//   - 4KiB 块预分配，块内指针线性推进（bump-pointer），小分配零 malloc 调用。
//   - 大对象（> kBlockSize/4 = 1KiB）独立 malloc，避免撑爆块内剩余空间。
//   - Reset()/析构 O(块数) 整体释放，无逐对象析构开销（对象须可平凡丢弃）。
// 性能相关: 写路径每条记录仅一次指针加法即可分配节点头+next 数组+key+value，
//   显著减少 malloc/free 次数与堆碎片，是 memtable 写吞吐的基础设施。
// 注意事项: 非线程安全——每个跳表分片独占一个 Arena，由 shard_mu_ 串行化；
//   AllocateAligned 以 align-1 字节额外空间实现对齐；alignment_slack 统计实际前置填充；
//   分配失败直接 abort（OOM 视为不可恢复）。
// ============================================================================
#pragma once
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <vector>
#include "lsm/metrics.h"

namespace lsm {

// Arena 分配器：
//   - 4KB 块预分配，小对象从块内线性切分，避免逐节点 malloc
//   - 大对象（> kBlockSize/4）独立 malloc，不浪费块空间
//   - Reset() 批量释放，O(块数) 回收整个 MemTable 分片
//   - 非线程安全：由调用者保证（每个跳表分片独占一个 Arena，
//     写者由 MemTable::shard_mu_[shard] 串行化）
class Arena {
public:
    // 标准块大小 4KiB（字节），与常见页/缓存行粒度对齐；沿用 LevelDB 取值。
    static constexpr size_t kBlockSize = 4096;

    Arena() = default;
    ~Arena() { Reset(); }  // 析构即整体释放全部块与大对象

    Arena(const Arena&) = delete;             // 禁拷贝：独占裸内存所有权
    Arena& operator=(const Arena&) = delete;

    // 功能: 分配 bytes 字节（不保证对齐）。
    // 原理: 快路径 bump-pointer——当前块剩余够用则仅指针加法 + 减法，
    //   无 malloc、无锁，是写热点路径；不够则走慢路径换块/独立分配。
    // 参数: bytes 字节数。返回: 可写内存指针；bytes==0 返回 nullptr。
    // 线程安全: 非线程安全，调用方串行化。
    char* Allocate(size_t bytes, MemTableWriteMetrics* metrics = nullptr) {
        if (bytes == 0) return nullptr;
        if (bytes <= alloc_bytes_remaining_) {
            ScopedDurationRecorder timer(metrics ? metrics->arena_fast_allocate : nullptr, metrics != nullptr);
            if (metrics && metrics->arena_fast_allocations)
                metrics->arena_fast_allocations->fetch_add(1, std::memory_order_relaxed);
            char* result = alloc_ptr_;
            alloc_ptr_ += bytes;
            alloc_bytes_remaining_ -= bytes;
            return result;
        }
        if (metrics && metrics->arena_fallback_allocations)
            metrics->arena_fallback_allocations->fetch_add(1, std::memory_order_relaxed);
        return AllocateFallback(bytes, metrics);
    }

    // 功能: 分配至少 bytes 字节且首地址按 align 对齐（align 须为 2 的幂）。
    // 原理: 多要 align-1 字节，再把返回地址向上取整到 align 边界；
    //   前置填充最多 align-1 字节，换取无额外簿记的对齐保证
    //   （跳表节点头含 atomic 指针，需要对齐存储）。
    // 参数: bytes 字节数；align 对齐字节数，默认 max_align_t。
    // 返回: 对齐后的指针；0 字节请求返回 nullptr。线程安全: 同 Allocate。
    char* AllocateAligned(size_t bytes, size_t align = alignof(std::max_align_t),
        MemTableWriteMetrics* metrics = nullptr) {
        if (bytes == 0) return nullptr;
        if (align == 0 || (align & (align - 1)) != 0 ||
            bytes > (std::numeric_limits<size_t>::max)() - (align - 1))
            std::abort();
        char* ptr = Allocate(bytes + align - 1, metrics);
        if (!ptr) return nullptr;
        const uintptr_t addr = reinterpret_cast<uintptr_t>(ptr);
        const uintptr_t padding_limit = static_cast<uintptr_t>(align - 1);
        if (addr > (std::numeric_limits<uintptr_t>::max)() - padding_limit)
            std::abort();
        const uintptr_t aligned = (addr + padding_limit) &
            ~static_cast<uintptr_t>(align - 1);
        const size_t slack = static_cast<size_t>(aligned - addr);
        if (metrics && metrics->arena_alignment_slack_bytes)
            metrics->arena_alignment_slack_bytes->fetch_add(slack, std::memory_order_relaxed);
        return reinterpret_cast<char*>(aligned);
    }

    // 已分配总内存（字节）= 标准块数 × 4KiB + 大对象累计；含块内未用部分。
    // 仅单线程/外部串行化下读取（vector 遍历非原子）。
    size_t MemoryUsage() const {
        size_t total = blocks_.size() * kBlockSize;
        total += large_bytes_;
        return total;
    }

    // 功能: 释放全部内存并复位游标，Arena 可复用。
    // 注意: 不调用对象析构——存放对象须可平凡丢弃（跳表节点满足）；
    //   调用后所有已发出指针立即失效。线程安全: 仅单线程/外部串行化。
    void Reset() {
        for (auto* b : blocks_) std::free(b);
        blocks_.clear();
        for (auto* b : large_allocations_) std::free(b);
        large_allocations_.clear();
        alloc_ptr_ = nullptr;
        alloc_bytes_remaining_ = 0;
        large_bytes_ = 0;
    }

private:
    // 功能: 慢路径——当前块放不下时的分配。
    // 分支: > 1KiB（kBlockSize/4）的大对象独立 malloc，避免为新块留下
    //   超过 3/4 的闲置空间；小对象新开一个 4KiB 标准块并立即切走 bytes，
    //   旧块剩余空间就此放弃（量级 < 1KiB，换取分配路径极简）。
    // 注意: malloc 失败直接 abort（OOM 不可恢复策略）。
    char* AllocateFallback(size_t bytes, MemTableWriteMetrics* metrics) {
        if (bytes > kBlockSize / 4) {
            ScopedDurationRecorder timer(metrics ? metrics->arena_large_object_allocate : nullptr, metrics != nullptr);
            char* result = static_cast<char*>(std::malloc(bytes));
            if (!result) std::abort();
            large_allocations_.push_back(result);
            large_bytes_ += bytes;
            if (metrics) {
                if (metrics->arena_large_objects) metrics->arena_large_objects->fetch_add(1, std::memory_order_relaxed);
                if (metrics->arena_large_object_bytes) metrics->arena_large_object_bytes->fetch_add(bytes, std::memory_order_relaxed);
            }
            return result;
        }
        ScopedDurationRecorder timer(metrics ? metrics->arena_standard_block_allocate : nullptr, metrics != nullptr);
        char* block = static_cast<char*>(std::malloc(kBlockSize));
        if (!block) std::abort();
        blocks_.push_back(block);
        alloc_ptr_ = block + bytes;
        alloc_bytes_remaining_ = kBlockSize - bytes;
        if (metrics) {
            if (metrics->arena_standard_blocks) metrics->arena_standard_blocks->fetch_add(1, std::memory_order_relaxed);
            if (metrics->arena_standard_block_bytes) metrics->arena_standard_block_bytes->fetch_add(kBlockSize, std::memory_order_relaxed);
        }
        return block;
    }

    std::vector<char*> blocks_;             // 已分配 4KiB 标准块首地址；仅本对象线程访问
    std::vector<char*> large_allocations_;  // 大对象独立分配首地址；仅本对象线程访问
    char*  alloc_ptr_ = nullptr;            // bump 游标：当前块下一个可分配地址
    size_t alloc_bytes_remaining_ = 0;      // 当前块剩余字节数
    size_t large_bytes_ = 0;                // 大对象累计字节数（供 MemoryUsage）
};

} // namespace lsm
