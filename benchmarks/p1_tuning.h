#pragma once
// ============================================================================
// 基准用的 P1 开关注入（仅 benchmark / 测试使用，库本身不读环境变量）
//
//   LSM_P1=1            把 P1 相关选项覆盖为推荐值（不是从全关闭状态切换为全开启）
//   LSM_WAL_SPIN_NS     单独覆盖 wal_spin_ns
//   LSM_WAL_DIRECT      单独覆盖 wal_direct_encode
//   LSM_LOCKFREE_BP     单独覆盖 lock_free_backpressure
//   LSM_WRITE_BUF       单独覆盖 write_buffer_bytes
//   LSM_ASYNC_ROTATE    单独覆盖 async_rotation_io
//   LSM_PAR_FLUSH       单独覆盖 parallel_flush_builders（同时把 flush_threads 抬到该值）
//   LSM_CAS_BATCH_ADAPTIVE  自适应 CAS 聚批：仅 writer admission > hardware_concurrency 时等待。
//   LSM_CAS_COMPLETION_SPINS CAS follower 等 leader 完成的自旋迭代数；0=立即 yield。
//   LSM_WAL_SYNC_INTERVAL_US  后台刷盘间隔（微秒）。0 = 每批返回前落盘。
//   LSM_WAL_BYTES_PER_SYNC    未刷盘字节达到该值时后台立即刷盘。0 = 不按字节触发。
//
// 全部未设置时不改动任何选项，行为与改造前逐字节一致。
//
// 默认值语义：此文件只在 benchmark/test 进程中将 Options 覆盖为实验值，库代码
// 本身不读取这些环境变量。当前 options.h 中 WAL 自旋、就地编码、无锁背压、
// 64KiB 写缓冲、异步轮转及 WAL-CAS 已默认开启；parallel_flush_builders 默认 1。
// 因此 LSM_P1=1 并不代表把所有优化从 off 切到 on，而是把多个选项统一覆写到
// 推荐值。A/B 必须打印并对比实际 Options，不能只依据 P1ModeName 标签推断差异。
// 单项归因优先显式设置变量，例如 LSM_PAR_FLUSH=4 或 LSM_WAL_SPIN_NS=12000。
// 注意: LSM_WIN_LOCKFREE_READ（Windows 去锁读开关）不在本文件处理，
// 由平台层 src/env_win.cpp 直接读取；LSM_CRC_BACKEND/LSM_HASH_BACKEND
// 同理在各自模块内读取。
// ============================================================================
#include <cstdlib>
#include <string>
#include "lsm/options.h"

namespace bench {

    // 功能: 布尔开关解析——仅当环境变量值恰为 "1" 时返回 true。
    // 注意: "true"/"yes"/"01" 等一律视为关（严格匹配，避免误开）。
    inline bool EnvFlag(const char* name) {
        const char* v = std::getenv(name);
        return v && std::string(v) == "1";
    }

    // 功能: 数值开关解析；未设置或空串返回 fallback（保持现值）。
    // 注意: strtoul 十进制解析，非法输入得 0——调用方需自知 0 的语义
    //（如 LSM_WAL_SPIN_NS=0 表示显式关闭自旋路径）。
    inline unsigned long EnvNum(const char* name, unsigned long fallback) {
        const char* v = std::getenv(name);
        if (!v || !*v) return fallback;
        return std::strtoul(v, nullptr, 10);
    }

    // 功能: 按环境变量把 P1 开关写入 Options。
    // 原理: 先应用 LSM_P1=1 的目标参数集，再让单项变量覆盖——
    //       单项优先级高于预设值，便于固定其余配置做单变量归因。
    // 参数: opt=待修改选项（基准在构造 DB 前调用）。
    // 线程安全: 仅单线程调用（DB 构造前）。
    inline void ApplyP1Tuning(lsm::Options* opt) {
        const bool all = EnvFlag("LSM_P1");
        // 分支: LSM_P1=1 → 覆盖为 P1 推荐参数值；其中一些值可能与库默认值相同。
        if (all) {
            opt->wal_spin_ns = 12000;          // P1-2: WAL 自旋 12µs + atomic::wait
                                               //（建议区间 8000~20000ns 的中间值）
            opt->wal_direct_encode = true;     // P1-3: WAL 记录就地编码，省三次分配/拷贝
            opt->lock_free_backpressure = true; // P1-5: 原子镜像背压快路径，免抢全局锁
            opt->write_buffer_bytes = 64 * 1024; // P1-1: 64KiB 用户态写缓冲，聚合小写
            opt->async_rotation_io = true;     // P1-6: WAL 创建+SyncDir 移出写独占区
            opt->flush_threads = 4;            // P1-4: flush 池 4 线程（默认 1）
            opt->parallel_flush_builders = 4;  // P1-4: 并行构建 4 个 SST，提交仍串行
            opt->compaction_heap_merge = true; // 4.1: min-heap k 路归并（O(log k)）
        }
        // 以下单项覆盖：设置了才生效，未设置保持上面（或库默认）的值。
        // LSM_HEAP_MERGE: 阶段 4.1 堆归并；"1" 开、其他值关（可显式关套餐项）。
        if (const char* v = std::getenv("LSM_HEAP_MERGE"))
            opt->compaction_heap_merge = std::string(v) == "1";
        // LSM_WAL_SPIN_NS: P1-2 自旋纳秒数；0=显式回落 condition_variable 路径。
        opt->wal_spin_ns = static_cast<uint32_t>(
            EnvNum("LSM_WAL_SPIN_NS", opt->wal_spin_ns));
        // LSM_WAL_DIRECT: P1-3 就地编码开关（产出 WAL 字节与关闭时完全相同）。
        if (const char* v = std::getenv("LSM_WAL_DIRECT"))
            opt->wal_direct_encode = std::string(v) == "1";
        // LSM_LOCKFREE_BP: P1-5 无锁背压快路径开关。
        if (const char* v = std::getenv("LSM_LOCKFREE_BP"))
            opt->lock_free_backpressure = std::string(v) == "1";
        // LSM_WRITE_BUF: P1-1 写缓冲字节数；0=关闭（每次 Append 直接系统调用）。
        opt->write_buffer_bytes = static_cast<size_t>(
            EnvNum("LSM_WRITE_BUF", opt->write_buffer_bytes));
        // LSM_ASYNC_ROTATE: P1-6 轮转 I/O 移出独占区开关（指针替换段仍持锁）。
        if (const char* v = std::getenv("LSM_ASYNC_ROTATE"))
            opt->async_rotation_io = std::string(v) == "1";
        // LSM_PAR_FLUSH: P1-4 并行构建度；1=严格串行（默认）。
        const unsigned long par = EnvNum("LSM_PAR_FLUSH",
            static_cast<unsigned long>(opt->parallel_flush_builders));
        opt->parallel_flush_builders = static_cast<int>(par);
        // 关键: 构建并行度 >1 时必须同步抬高 flush 池线程数，否则并行构建
        // 没有执行线程可用（parallel_flush_builders 仅在 flush_threads>1 时有意义）。
        if (par > 1 && opt->flush_threads < static_cast<int>(par))
            opt->flush_threads = static_cast<int>(par);
        // LSM_BATCH_FINISH: 批收尾批大小——只设 parallel_flush_builders、不抬
        // flush_threads（flush_threads=1 时本线程串行构建 + 提交前集中
        // SyncAndClose，摊薄设备落盘成本、不抢写者 CPU）。
        if (const char* v = std::getenv("LSM_BATCH_FINISH"))
            opt->parallel_flush_builders = std::atoi(v);
        // 与 lsm_bench 同一组变量。未设置时保持 0：sync_wal=true 仍是每批返回前落盘。
        opt->wal_sync_interval_us = static_cast<uint32_t>(
            EnvNum("LSM_WAL_SYNC_INTERVAL_US", opt->wal_sync_interval_us));
        opt->wal_bytes_per_sync = static_cast<size_t>(
            EnvNum("LSM_WAL_BYTES_PER_SYNC", opt->wal_bytes_per_sync));
        // 写吞吐瓶颈归因调参（仅基准）：memtable 阈值与 L0 触发/背压档位。
        // 增大 memtable → 减少 flush/L0 产出速率；抬高 L0 触发 → 减少归并频率。
        opt->memtable_entries = static_cast<size_t>(
            EnvNum("LSM_MEMTABLE_ENTRIES", opt->memtable_entries));
        opt->memtable_bytes = static_cast<size_t>(
            EnvNum("LSM_MEMTABLE_BYTES", opt->memtable_bytes));
        opt->level0_trigger = static_cast<int>(
            EnvNum("LSM_LEVEL0_TRIGGER", opt->level0_trigger));
        opt->immutable_stop_threshold = static_cast<size_t>(
            EnvNum("LSM_IMM_STOP", opt->immutable_stop_threshold));
        opt->immutable_slowdown_threshold = static_cast<size_t>(
            EnvNum("LSM_IMM_SLOWDOWN", opt->immutable_slowdown_threshold));
        opt->max_compaction_backlog = static_cast<size_t>(
            EnvNum("LSM_MAX_BACKLOG", opt->max_compaction_backlog));
        opt->compaction_threads = static_cast<int>(
            EnvNum("LSM_COMPACT_THREADS", opt->compaction_threads));
        opt->max_parallel_compactions = static_cast<int>(
            EnvNum("LSM_COMPACT_PARALLEL", opt->max_parallel_compactions));
        opt->subcompaction_threads = static_cast<int>(
            EnvNum("LSM_SUBCOMPACTION", opt->subcompaction_threads));
        opt->background_write_rate = static_cast<uint64_t>(
            EnvNum("LSM_BG_RATE", opt->background_write_rate));
        // WAL 无锁 CAS leader 开关（A/B）：LSM_WAL_CAS=1 启用。
        if (const char* v = std::getenv("LSM_WAL_CAS"))
            opt->wal_cas = std::string(v) == "1";
        // C.5: 压缩配置环境变量（基准/调参用）。
        // LSM_COMPRESSION: none/lz4/zstd（未设保持现值，默认 none）。
        // LSM_BOTTOM_COMPRESSION: none/lz4/zstd（最底层压缩，配合 LSM_USE_BOTTOM_COMPRESSION=1）。
        // LSM_USE_BOTTOM_COMPRESSION: 1=启用分层压缩（底层用 bottommost_compression）。
        if (const char* v = std::getenv("LSM_COMPRESSION")) {
            std::string s(v);
            if (s == "lz4") opt->compression = lsm::CompressionType::kLZ4;
            else if (s == "zstd") opt->compression = lsm::CompressionType::kZstd;
            else if (s == "none") opt->compression = lsm::CompressionType::kNone;
        }
        if (const char* v = std::getenv("LSM_BOTTOM_COMPRESSION")) {
            std::string s(v);
            if (s == "lz4") opt->bottommost_compression = lsm::CompressionType::kLZ4;
            else if (s == "zstd") opt->bottommost_compression = lsm::CompressionType::kZstd;
            else if (s == "none") opt->bottommost_compression = lsm::CompressionType::kNone;
        }
        opt->use_bottommost_compression = (EnvNum("LSM_USE_BOTTOM_COMPRESSION",
            opt->use_bottommost_compression ? 1 : 0) != 0);
        // ---- 写放大治理 / DownForce 决策旋钮（仅基准）----
        // LSM_POLICY: 0=leveled 1=size-tiered 2=hybrid（未设保持现值）。
        if (const char* v = std::getenv("LSM_POLICY")) {
            const unsigned long p = std::strtoul(v, nullptr, 10);
            if (p <= 2) opt->compaction_style = static_cast<lsm::CompactionStyle>(p);
        }
        // LSM_LEVEL_BASE: L1 目标容量（字节）；LSM_LEVEL_MULT: 层间倍数×10
        //（如 100=10.0，避免浮点环境变量解析）。
        opt->max_bytes_for_level_base = static_cast<size_t>(
            EnvNum("LSM_LEVEL_BASE", opt->max_bytes_for_level_base));
        if (const char* v = std::getenv("LSM_LEVEL_MULT")) {
            const unsigned long m = std::strtoul(v, nullptr, 10);
            if (m >= 10) opt->max_bytes_for_level_multiplier = static_cast<double>(m) / 10.0;
        }
        // LSM_TIERED_FANOUT: tiered 扇出；LSM_MAX_FILE: 单 SST 上限字节。
        opt->tiered_fanout = static_cast<int>(
            EnvNum("LSM_TIERED_FANOUT", opt->tiered_fanout));
        opt->max_file_size = static_cast<size_t>(
            EnvNum("LSM_MAX_FILE", opt->max_file_size));
        // ---- sync=on 路径调优旋钮（2026-12-05 默认值盘点新增）----
        // LSM_WAL_GROUP_US: leader 聚批窗口上限（µs）；0=关闭聚批。
        opt->wal_group_commit_us = static_cast<uint32_t>(
            EnvNum("LSM_WAL_GROUP_US", opt->wal_group_commit_us));
        // LSM_CAS_BATCH_US: CAS leader 路径聚批窗口（µs）；0=关（默认，就绪即刷）。
        opt->wal_cas_batch_us = static_cast<uint32_t>(
            EnvNum("LSM_CAS_BATCH_US", opt->wal_cas_batch_us));
        if (const char* v = std::getenv("LSM_CAS_BATCH_ADAPTIVE"))
            opt->wal_cas_batch_adaptive = std::string(v) == "1";
        opt->wal_cas_completion_spin_iterations = static_cast<uint32_t>(
            EnvNum("LSM_CAS_COMPLETION_SPINS", opt->wal_cas_completion_spin_iterations));
        // LSM_WAL_PREALLOC: WAL 预分配粒度（字节）；0=关闭。
        opt->wal_preallocate_bytes = static_cast<size_t>(
            EnvNum("LSM_WAL_PREALLOC", opt->wal_preallocate_bytes));
        // LSM_CACHE_SHARD: 块缓存分片位数；LSM_RESTART: 块重启点间隔。
        opt->block_cache_shard_bits = static_cast<int>(
            EnvNum("LSM_CACHE_SHARD", opt->block_cache_shard_bits));
        opt->block_restart_interval = static_cast<size_t>(
            EnvNum("LSM_RESTART", opt->block_restart_interval));
        // ---- 其余主要运行参数覆盖（与 options.h 全字段对齐，便于 A/B 归因）----
        // LSM_SYNC_WAL: 写持久化开关（1=每批落盘）。
        if (const char* v = std::getenv("LSM_SYNC_WAL"))
            opt->sync_wal = std::string(v) == "1";
        // LSM_CACHE_CAPACITY: 块缓存容量（字节）；LSM_BLOCK_SIZE: 块大小。
        opt->block_cache_capacity = static_cast<size_t>(
            EnvNum("LSM_CACHE_CAPACITY", opt->block_cache_capacity));
        opt->block_size = static_cast<size_t>(
            EnvNum("LSM_BLOCK_SIZE", opt->block_size));
        // LSM_USE_BLOOM: 布隆过滤器开关；LSM_BLOOM_BITS: 每键位数。
        if (const char* v = std::getenv("LSM_USE_BLOOM"))
            opt->use_bloom = std::string(v) == "1";
        opt->bloom_bits_per_key = static_cast<int>(
            EnvNum("LSM_BLOOM_BITS", opt->bloom_bits_per_key));
        // LSM_MMAP: 读路径 mmap 开关；LSM_DIRECT_IO: 读路径 Direct I/O 开关。
        if (const char* v = std::getenv("LSM_MMAP"))
            opt->use_mmap_reads = std::string(v) == "1";
        if (const char* v = std::getenv("LSM_DIRECT_IO"))
            opt->use_direct_io_reads = std::string(v) == "1";
        // LSM_MEMTABLE_SHARDS: 分片跳表分片数（0=自适应）。
        opt->memtable_shards = static_cast<int>(
            EnvNum("LSM_MEMTABLE_SHARDS", opt->memtable_shards));
        // LSM_MEMTABLE_TYPE: skiplist / append-only-simd。
        if (const char* v = std::getenv("LSM_MEMTABLE_TYPE")) {
            std::string s(v);
            if (s == "append-only-simd") opt->memtable_type = lsm::MemTableType::kAppendOnlySimd;
            else opt->memtable_type = lsm::MemTableType::kSkipList;
        }
        // LSM_BG_INTERVAL: 后台巡检周期（毫秒）；LSM_SLOWDOWN_DELAY: 背压短睡毫秒。
        opt->bg_interval_ms = static_cast<int>(
            EnvNum("LSM_BG_INTERVAL", opt->bg_interval_ms));
        opt->write_slowdown_delay_ms = static_cast<uint32_t>(
            EnvNum("LSM_SLOWDOWN_DELAY", opt->write_slowdown_delay_ms));
        // LSM_PIPELINE_IO: compaction 流水 I/O 开关。
        if (const char* v = std::getenv("LSM_PIPELINE_IO"))
            opt->pipelined_compaction_io = std::string(v) == "1";
        // LSM_DISABLE_INTRA_L0: 关 intra-L0；LSM_MAX_LEVELS: 层数上限。
        if (const char* v = std::getenv("LSM_DISABLE_INTRA_L0"))
            opt->disable_intra_l0 = std::string(v) == "1";
        opt->max_levels = static_cast<int>(
            EnvNum("LSM_MAX_LEVELS", opt->max_levels));
        // LSM_L0_OLDEST_N: L0 最老 N 部分下推（0=关，历史卡死旋钮仅供实验）。
        opt->l0_compaction_oldest_n = static_cast<int>(
            EnvNum("LSM_L0_OLDEST_N", opt->l0_compaction_oldest_n));
        // LSM_INDEX_INTERVAL: 索引间隔（数据块索引密度）。
        opt->index_interval = static_cast<int>(
            EnvNum("LSM_INDEX_INTERVAL", opt->index_interval));
    }

    // 功能: 返回参数覆盖方式标签。标签不代表任何机制是否实际开启；
    //       具体有效值必须以 benchmark 输出的 [BENCH-OPTIONS] 为准。
    inline const char* P1ModeName() {
        return EnvFlag("LSM_P1") ? "p1-target-overrides" : "options-defaults";
    }

} // namespace bench