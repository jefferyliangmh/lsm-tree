// ============================================================================
// 文件: include/lsm/db.h
// 模块: LSM-Tree KV 引擎门面
// 职责: DB 类的对外接口（Put/Delete/Write/Get/Flush/Compact）与全部内部
//       状态声明；另定义统计快照结构 Stats / WritePathStats。
//
// 设计要点:
//   - 写路径：Put/Delete/Write 统一走 WriteInternal（P1-7）→ 背压 →
//     WAL 组提交（leader/follower）→ memtable Add → 阈值触发轮转。
//   - 读路径：Get/MultiGet 先固定 SuperVersion，再 acquire 读取连续完成水位，
//     避免并发批次乱序完成时暴露部分 WriteBatch；全程不拿写锁。
//   - 背压三档：immutable ≥ stop 阻塞等 flush；immutable ≥ slowdown 且 L0
//     文件数达到 max(level0_trigger*2, 4) 才短睡（L0 健康时不因队列到 2
//     就每个 Put 睡 1ms）；compaction backlog 超限再短睡。P1-5 用原子镜像
//     走无锁快路径。
//   - 后台：flush 池 + compaction 池分离（scheduler_）；P1-4 并行构建 SST、
//     串行按序提交 VersionEdit（MANIFEST 顺序性不可乱）。
//   - P1-6 轮转：WAL 创建 + SyncDir 移出 write_mu_ 独占区，rotate_mu_
//     串行化轮转 I/O；指针替换段仍持独占锁。封存水位与新 WAL 的下一序号
//     必须在独占锁之后重读 seq_（异步窗口内写者还会继续发号）。
// 性能相关: 写吞吐取决于 WAL 批聚合与背压；读吞吐取决于 SuperVersion 与
//           block cache/bloom。锁体系见各成员注释。
// 注意事项: 成员声明顺序即构造顺序（block_cache_ 先于 versions_，
//           scheduler_ 先于 bg_），不可重排；同一 db_path 进程间/进程内
//           双重互斥，禁止双开。
//   - PL-D6 删除持久化契约: 废弃文件删除（obsolete WAL、compaction 旧 SST、
//     快照切换后的旧 MANIFEST）之后均补 SyncDir 固化目录项，防止掉电复活
//     已删文件。失败语义分级: obsolete WAL 的删除后目录同步失败上抛
//     （Flush 返回错误；数据已提交进 SST/MANIFEST，重开幂等重试清理）；
//     compaction 旧 SST 与旧 MANIFEST 的删除后目录同步失败仅记日志
//     （提交已完成，复活不破坏正确性——MANIFEST 权威 + Recover 孤儿清理
//     兜底回收）。Windows 目录同步在底层明确报告不支持时 best-effort
//     放行（见 env_win.cpp SyncDir），不等同 POSIX fsync(dirfd)。
// ============================================================================
#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include "lsm/block_cache.h"
#include "lsm/compaction.h"
#include "lsm/db_iterator.h"
#include "lsm/rate_limiter.h"
#include "lsm/memtable.h"
#include "lsm/options.h"
#include "lsm/filter_policy.h"
#include "lsm/metrics.h"
#include "lsm/merge_operator.h"
#include "lsm/scheduler.h"
#include "lsm/snapshot.h"
#include "lsm/sstable.h"
#include "lsm/status.h"
#include "lsm/version.h"
#include "lsm/version_set.h"
#include "lsm/wal.h"
#include "lsm/write_batch.h"
#include "lsm/write_options.h"

namespace lsm {

    // 写路径分段耗时快照（GetStats 填充）。纯值类型，无并发属性。
    // 计时字段仅在 collect_write_path_stats=true 时非零；单位见各行。
    // WAL 细分项 = 已轮转代际的累计 + 当前活跃 WAL 的实时值。
    struct WritePathStats {
        // 高频阶段各自维护独立采样分母；*_ns 是该阶段样本均值 × eligible 数的估计值。
        // 只有对应 DurationSnapshot::EstimatedTotalNsAvailable() 为 true 时才有效；
        // 普通 GetStats() 弱一致快照的 *_ns 为 0 占位，不代表真实零耗时。
        // sample_every=1 时全采样；sample_every=0 时只累计 eligible 数，不产生时长样本。
        uint64_t capacity_wait_ns = 0;       // WaitForWriteCapacity 整体准入耗时：检查 + 阻塞
        uint64_t write_lock_wait_ns = 0;     // 估计的 write_mu_ 共享锁等待（ns）
        uint64_t wal_append_ns = 0;          // 估计的 WAL Append/AppendBatch 全程（ns）
        uint64_t memtable_lock_wait_ns = 0;  // 估计的 memtable_mu_ 等待（ns）
        uint64_t memtable_add_ns = 0;        // 估计的 MemTable Add/ApplyWrite 循环；不含慢路径锁等待（ns）
        uint64_t rotation_ns = 0;            // 估计的前台轮转耗时（ns）
        uint64_t wal_mutex_wait_ns = 0;      // WAL 组提交锁等待（ns）
        uint64_t wal_queue_wait_ns = 0;      // 传统组提交 follower 的 cv 等待（ns；与 Append/Sync 可能重叠）
        uint64_t wal_ticket_wait_ns = 0;     // 编码顺序票号等待（ns；自旋+cv）
        uint64_t wal_cas_completion_wait_ns = 0; // CAS 入队后等待批次完成（ns；与 leader Append/Sync 重叠）
        DurationSnapshot wal_group_commit_wait; // legacy leader 主动聚批窗口，可能与 follower 等待重叠
        uint64_t wal_append_io_ns = 0;       // leader WritableFile::Append（ns）
        uint64_t wal_flush_to_os_ns = 0;     // WritableFile::Flush，排空用户态缓冲到 OS（ns）
        uint64_t wal_sync_ns = 0;            // 活跃 WAL 数据段的 WritableFile::Sync（不含空预建段初始化）（ns）
        uint64_t wal_batches = 0;            // WAL 批次数（批）；records/batches = 平均批聚合度
        uint64_t wal_records = 0;            // WAL 记录数（条）
        // WAL 批次大小直方图：wal_batch_hist[i] = 恰好 i 条的批次数（i=1..7），
        // [8] = 条数 >= 8 的批次数。用于跟踪组提交聚合度（确认「每批 1 条」）。
        uint64_t wal_batch_hist[9] = { 0 };
        uint64_t background_flush_ns = 0;    // 后台 flush 耗时累计（ns）
        uint64_t background_flushes = 0;     // 后台 flush 轮次（次）
        uint64_t flush_mutex_wait_ns = 0;    // 获取 flush_mu_ 的等待累计（ns，C2；前台 Flush/后台工单）
        uint64_t immutable_publish_ns = 0;   // immutable 入队→发布进读视图的延迟累计（ns，C2；按表计）
        uint64_t compaction_lock_hold_ns = 0; // compaction_mu_ 持有时长累计（ns，C2；前台/后台/检查点）
        // 固定内存近似延迟分布；eligible_count 是进入计时点的调用数，count 是样本数。
        // 写路径 1/64 采样，后台阶段全量采样。各直方图独立累计，父子阶段及并行任务
        // 的 inclusive 时长会重叠，严禁将这些分布相加推导总耗时。
        LatencyHistogramSnapshot write_latency;
        LatencyHistogramSnapshot flush_latency;
        LatencyHistogramSnapshot flush_build_latency;
        LatencyHistogramSnapshot compaction_latency;

        // 阶段计时快照含 sampled calls、eligible_calls 与 sampling_interval。
        // wal_encode、compaction_input_read、compaction_output_build 按选项采样；
        // compaction_output_finish 与其它阶段为全量计时。total_ns 是真实样本耗时和，
        // EstimatedTotalNs() 是按间隔扩展的估计值。并行任务以及 inclusive 父子阶段可能重叠，
        // 不可简单相加推导端到端耗时或百分比。
        DurationSnapshot wal_encode;               // WAL 记录编码/CRC（Append、AppendBatch）
        DurationSnapshot wal_metadata_commit;      // WAL durable-boundary batch callback（含真实 Edit 与 no-op 覆盖判定）
        DurationSnapshot flush_builder_open;         // 创建/打开 flush TableBuilder 输出文件
        DurationSnapshot flush_iterate_add;           // immutable 遍历、Add 与 meta block 构建
        DurationSnapshot flush_finish;              // TableBuilder Finish/FinishUnsynced 内容收尾
        DurationSnapshot flush_file_sync;            // FinishUnsynced 后的 SyncAndClose；仅延迟同步路径
        DurationSnapshot flush_directory_sync;       // SST 目录项 SyncDir
        DurationSnapshot flush_reader_open;          // 新 SST TableReader::Open
        DurationSnapshot flush_manifest_commit;      // VersionSet::LogAndApply
        DurationSnapshot flush_publish;              // immutable 出队与 SuperVersion 发布
        DurationSnapshot flush_reclaim;               // 旧 WAL 回收
        DurationSnapshot compaction_plan;             // PickCompaction 规划（每轮）
        DurationSnapshot compaction_prepare;          // 输入 reader/快照/建表参数准备
        DurationSnapshot compaction_run;              // RunCompactionJob 任务级（inclusive）
        DurationSnapshot compaction_input_read;       // Iterator/Prefetch 输入读取（阶段级）
        DurationSnapshot compaction_merge_pipeline;   // 执行器归并主段（inclusive）
        DurationSnapshot compaction_output_open;      // 创建/打开 compaction 输出 TableBuilder
        DurationSnapshot compaction_output_build;     // 输出 SST 逐条 Add（高频采样）
        DurationSnapshot compaction_output_sync;      // 输出 SST Sync/Close
        DurationSnapshot compaction_commit;           // 提交总段（inclusive）
        DurationSnapshot compaction_directory_sync;  // 输出/回收目录项同步
        DurationSnapshot compaction_reader_open;      // 输出 SST reader 打开
        DurationSnapshot compaction_manifest_commit; // VersionSet::LogAndApply
        DurationSnapshot compaction_reclaim;          // 旧 SST cache eviction + 删除 + 目录同步
        // 末尾字段，保持旧版 WritePathStats 聚合初始化顺序。
        DurationSnapshot compaction_output_finish;     // 每个输出 SST 的 FinishUnsynced（全量计时）
        // 新增字段追加于末尾，避免改变既有聚合初始化顺序。
        uint64_t wal_append_io_calls = 0;
        uint64_t wal_flush_to_os_calls = 0;
        uint64_t wal_sync_calls = 0;
        DurationSnapshot capacity_wait;
        DurationSnapshot write_lock_wait;
        DurationSnapshot wal_append;
        DurationSnapshot memtable_lock_wait;
        DurationSnapshot memtable_add;
        DurationSnapshot rotation;
        // CAS leader 的主动聚批等待；与入队后批完成等待、Append/Sync 区间重叠。
        DurationSnapshot wal_cas_batch_wait;
        // 写入协调微阶段。父子阶段存在包含关系，不可将它们与 write_latency 相加。
        DurationSnapshot checkpoint_gate_wait;
        DurationSnapshot completion_prepare;
        DurationSnapshot completion_publish;
        DurationSnapshot completion_lock_wait;
        DurationSnapshot write_batch_accounting;
        DurationSnapshot read_your_writes_publish;
        DurationSnapshot memtable_key_encode;
        DurationSnapshot memtable_shard_lock_wait;
        DurationSnapshot memtable_skiplist_search;
        DurationSnapshot memtable_skiplist_node_create;
        DurationSnapshot memtable_skiplist_node_link;
        DurationSnapshot memtable_skiplist_random_height;
        DurationSnapshot memtable_skiplist_node_initialize;
        DurationSnapshot memtable_skiplist_node_copy;
        DurationSnapshot memtable_skiplist_accounting;
        DurationSnapshot memtable_arena_fast_allocate;
        DurationSnapshot memtable_arena_standard_block_allocate;
        DurationSnapshot memtable_arena_large_object_allocate;
        DurationSnapshot memtable_flat_chunk_allocate;
        DurationSnapshot memtable_meta_lock_wait;
        DurationSnapshot memtable_meta_append;
        DurationSnapshot memtable_flat_record_append;
        DurationSnapshot memtable_flat_run_merge;
        DurationSnapshot memtable_flat_snapshot_publish;
        DurationSnapshot memtable_flat_index_accounting;
        DurationSnapshot rotation_lock_wait;
        DurationSnapshot rotation_prepare;
        DurationSnapshot rotation_commit;
        DurationSnapshot flush_schedule_submit;
        DurationSnapshot compaction_schedule_submit;
        uint64_t skiplist_node_allocations = 0;
        uint64_t skiplist_node_bytes = 0;
        uint64_t arena_fast_allocations = 0;
        uint64_t arena_fallback_allocations = 0;
        uint64_t arena_standard_blocks = 0;
        uint64_t arena_large_objects = 0;
        uint64_t arena_standard_block_bytes = 0;
        uint64_t arena_large_object_bytes = 0;
        uint64_t arena_alignment_slack_bytes = 0;
        uint64_t flat_chunk_bytes = 0;
        uint64_t skiplist_key_heap_fallbacks = 0;
        uint64_t skiplist_search_steps = 0;
        uint64_t skiplist_comparisons = 0;
        uint64_t meta_records = 0;
        uint64_t flat_chunk_allocations = 0;
        uint64_t flat_run_merge_records = 0;
        uint64_t completion_out_of_order_ranges = 0;
        uint64_t completion_max_pending_ranges = 0;
        // WAL 内部拆分：CAS 队列节点/预留/链接/消费、IO 锁、缓冲组装和持久边界。
        DurationSnapshot wal_cas_node_acquire;
        DurationSnapshot wal_cas_node_recycle;
        DurationSnapshot wal_cas_enqueue_reserve;
        DurationSnapshot wal_cas_enqueue_link;
        DurationSnapshot wal_cas_queue_drain;
        DurationSnapshot wal_cas_batch_assemble;
        DurationSnapshot wal_io_mutex_wait;
        DurationSnapshot wal_batch_buffer_build;
        DurationSnapshot wal_prepare_write;
        DurationSnapshot wal_durable_boundary;     // Durable-boundary callback/batch，记录 WAL Sync 后元数据提交耗时
        uint64_t wal_cas_pool_hits = 0;
        uint64_t wal_cas_pool_misses = 0;
        uint64_t wal_cas_queue_reserve_retries = 0;
        uint64_t wal_cas_leader_contention = 0;
        uint64_t wal_cas_completion_spin_iterations = 0;
        uint64_t wal_cas_completion_yields = 0;
        // 准入决策和真实阻塞拆分；capacity_wait 保留为整个准入函数父阶段。
        DurationSnapshot capacity_fast_check;
        DurationSnapshot capacity_stop_wait;
        DurationSnapshot capacity_slowdown_wait;
        DurationSnapshot capacity_compaction_backlog_wait;
        // 本轮补齐的隐藏开销节点。保持追加，避免改变历史聚合初始化顺序。
        DurationSnapshot capacity_mutex_wait;
        DurationSnapshot capacity_recheck_lock_wait;
        DurationSnapshot completion_prepare_lock_wait;
        DurationSnapshot completion_prepare_reserve;
        DurationSnapshot completion_range_update;
        DurationSnapshot ryw_cache_miss_lock_wait;
        DurationSnapshot rotation_write_lock_wait;
        DurationSnapshot rotation_memtable_lock_wait;
        DurationSnapshot rotation_file_number_lock_wait;
        DurationSnapshot memtable_global_accounting;
        DurationSnapshot memtable_flat_global_accounting;
        DurationSnapshot write_commit_accounting;
        DurationSnapshot wal_cas_hole_wait;
        uint64_t write_loop_attempts = 0;
        uint64_t write_checkpoint_retries = 0;
        uint64_t write_capacity_retries = 0;
        uint64_t completion_range_search_steps = 0;
        uint64_t completion_range_shifted_pairs = 0;
        uint64_t completion_ranges_absorbed = 0;
        uint64_t completion_range_reserves = 0;
        uint64_t completion_range_reserved_pairs = 0;
        uint64_t ryw_cache_hits = 0;
        uint64_t ryw_cache_misses = 0;
        uint64_t wal_cas_hole_wait_timeouts = 0;
        uint64_t wal_cas_hole_wait_wakeups = 0;
        // 锁持有区间与等待区间严格分离；所有 hold 计时在真实 unlock 前结算。
        DurationSnapshot write_lock_hold;
        DurationSnapshot memtable_lock_hold;
        DurationSnapshot completion_lock_hold;
        uint64_t flush_mutex_hold_ns = 0;
        uint64_t compaction_mutex_wait_ns = 0;
        // 活跃写者未超过硬件并发数（或显式 sync 请求）时跳过自适应聚批窗口。
        uint64_t wal_cas_batch_adaptive_skips = 0;
        // Flush/Compaction 全局串行锁的等待与持有分布。
        LatencyHistogramSnapshot flush_mutex_wait_latency;
        LatencyHistogramSnapshot flush_mutex_hold_latency;
        LatencyHistogramSnapshot compaction_mutex_wait_latency;
        LatencyHistogramSnapshot compaction_mutex_hold_latency;
        // WAL MANIFEST group commit：队列瞬时状态为弱一致观测；提交批次数/descriptor
        // 数均为自打开以来累计值。batched_descriptors 表示同批额外 descriptor 数，
        // 不等同于 VersionEdit 中被折叠掉的 tag8 数量。
        uint64_t wal_manifest_outstanding_descriptors = 0;
        uint64_t wal_manifest_outstanding_bytes = 0;
        uint64_t wal_manifest_queued_descriptors = 0;
        uint64_t wal_manifest_inflight_descriptors = 0;
        uint64_t wal_manifest_peak_outstanding_descriptors = 0;
        uint64_t wal_manifest_peak_outstanding_bytes = 0;
        uint64_t wal_manifest_boundary_batches = 0;
        uint64_t wal_manifest_boundary_descriptors = 0;
        uint64_t wal_manifest_batched_descriptors = 0;
        uint64_t wal_manifest_batch_limit_descriptors = 1; // 配置上限；默认 1 表示关闭聚合
        uint64_t wal_manifest_max_batch_descriptors = 0;   // 自打开以来观测到的最大批大小
        uint64_t wal_manifest_boundary_batch_failures = 0;
        uint64_t wal_manifest_edit_attempts = 0;
        uint64_t wal_manifest_edit_successes = 0;
        uint64_t wal_manifest_edit_failures = 0;
        uint64_t wal_manifest_noop_batches = 0;
        uint64_t wal_manifest_batch_wait_us = 0; // 配置的最大等待窗口
        uint64_t wal_manifest_batch_wait_calls = 0;
        uint64_t wal_manifest_batch_wait_timeouts = 0;
        uint64_t wal_manifest_batch_wait_ns = 0;
    };

    // 引擎观测快照（GetStats 一次性拷贝）。纯值类型，无并发属性；
    // 各计数为读取瞬间的 relaxed 快照，字段间不保证同一时刻一致。
    struct Stats {
        // GetStats 是观测快照：多个 relaxed 原子和互斥区读取并非同一时刻，
        // 不得用于事务正确性、持久性或一致性判定。
        bool weakly_consistent = true;
        uint64_t puts = 0, gets = 0, flushes = 0, compactions = 0;  // 写入条数/读次数/flush 次数/归并次数（次）
        // DB 写 API 请求级计数：calls/success/fail 以一次 WriteBatch/Put 调用为单位。
        uint64_t write_calls = 0, write_successes = 0, write_failures = 0;
        uint64_t write_error_not_found = 0, write_error_corruption = 0;
        uint64_t write_error_io = 0, write_error_invalid_argument = 0, write_error_busy = 0;
        WritePathStats write_path;               // 写路径分段耗时（见上）
        size_t memtable_entries = 0;             // 当前活跃 memtable 条数（条）
        size_t memtable_arena_bytes = 0;         // 当前活跃 memtable arena 占用（字节）
        size_t immutable_memtables = 0;          // 当前 immutable 队列长度（个）
        size_t immutable_memtables_peak = 0;     // immutable 队列历史峰值（个，背压健康度）
        uint64_t write_slowdowns = 0;            // 触发 slowdown 短睡次数（次）
        uint64_t write_stops = 0;                // 触发 stop 阻塞次数（次）
        uint64_t user_write_bytes = 0;           // 用户写入 key+value 累计（字节）
        uint64_t flush_bytes = 0;                // flush 产出 SST 累计（字节）
        uint64_t compaction_input_bytes = 0;     // 归并输入读取累计（字节）；用于归并 I/O 与读放大诊断
        uint64_t compaction_output_bytes = 0;    // 归并输出累计（字节）
        uint64_t block_reads = 0;                // 同步 SST 逻辑块读取数（进程级；非物理设备 I/O）
        uint64_t block_read_bytes = 0;           // 同步 SST 逻辑块读取字节（含 trailer，进程级）
        uint64_t block_cache_lookups = 0;        // block cache Lookup 次数（进程级）
        uint64_t block_cache_hits = 0;           // Lookup 命中次数（进程级）
        uint64_t block_cache_misses = 0;         // Lookup 未命中次数（进程级）
        uint64_t prefetch_blocks = 0;            // 预取块数（块，进程级）
        uint64_t prefetch_bytes = 0;             // 预取字节（字节，进程级）
        uint64_t filter_lookups = 0;             // 过滤器查询数（次，本库累计）
        uint64_t filter_rejects = 0;             // 过滤器判不存在（次，当前窗口）
        uint64_t filter_false_positives = 0;     // 假阳性（次，当前窗口）；fpr = fp/(fp+rejects)
        uint64_t filter_hits = 0;                // 过滤器判可能存在（次，当前窗口）
        int tuned_bloom_bits = 0;                // 当前自适应位宽（bit/key）
        uint64_t scheduler_flush_tasks = 0;      // flush 池已完成任务（次）
        uint64_t scheduler_compaction_tasks = 0; // compaction 池已完成任务（次）
        size_t flush_queue_depth = 0;            // 兼容字段：排队 + 在途（backlog）；新代码用显式字段
        size_t compaction_queue_depth = 0;       // 兼容字段：排队 + 在途（backlog）
        // 调度器累计计数可由相邻采样点差分得到窗口速率；队列/在途年龄是当前观测。
        uint64_t flush_tasks_submitted = 0, flush_tasks_started = 0;
        uint64_t compaction_tasks_submitted = 0, compaction_tasks_started = 0;
        size_t flush_tasks_inflight = 0, compaction_tasks_inflight = 0;
        // queue_wait_ns 是各个已开始任务的排队等待时长累计和（ns），不是窗口墙钟；
        uint64_t flush_queue_wait_ns = 0, compaction_queue_wait_ns = 0;
        // task_run_ns 是各个已完成任务运行时长累计和（ns）；任务并行时区间会重叠。
        // 因此累计值/窗口增量可以超过真实墙钟时长，不能直接当作单任务耗时。
        uint64_t flush_task_run_ns = 0, compaction_task_run_ns = 0;
        uint64_t flush_queue_oldest_age_ns = 0, compaction_queue_oldest_age_ns = 0;
        uint64_t flush_inflight_oldest_age_ns = 0, compaction_inflight_oldest_age_ns = 0;
        size_t active_snapshots = 0;             // B.3: 活跃读快照数（个）；长期不降=快照泄漏信号
        uint64_t io_overlap_events = 0;          // flush 与 compaction 同时在跑的事件数（次）
        std::string memtable_type;               // memtable 实现名（展示）
        std::string filter_kind;                 // 过滤器实现名（展示）
        std::string compaction_io;               // compaction I/O 模式名（pipelined/sync）
        std::vector<uint64_t> level_bytes;       // 各层 SST 总字节（字节，下标=层号）
        std::vector<size_t> level_files;         // 各层文件数（个，下标=层号）
        // 计划 C.3：待归并字节估算（字节）——写停前瞻预警指标（纯观测，不参与
        // 调度）。口径：L0 超出 level0_trigger 的文件数 × L0 平均文件字节
        //（L0 全量下推，超触发部分都要经 L0→L1 重写）+ Σ Ln 超出目标容量字节。
        // 与 write_stops 正相关（soak 验证）；持续上涨预示即将写停。
        uint64_t pending_compaction_bytes = 0;
        // DownForce 决策观测：多任务挑选时候选数与因跨层文件相交被拦截数。
        // 拦截率 = blocked/candidates；高拦截率说明跨层并行被文件冲突锁死。
        uint64_t compaction_conflict_candidates = 0;
        uint64_t compaction_conflict_blocked = 0;
        // 按目标层分解的归并产出（字节，下标=目标层号）——写放大治理依据：
        // 哪一层贡献了最多重写字节。尺寸 = max_levels。
        std::vector<uint64_t> compaction_output_by_level;
        // 按目标层分解的归并任务数（次，下标=目标层号）。
        std::vector<uint64_t> compaction_tasks_by_level;
        // 等待队列与总 backlog 分离；backlog = queued + running。
        // 历史 *_queue_depth 字段保留并继续等于 backlog。
        size_t flush_queued_tasks = 0, compaction_queued_tasks = 0;
        size_t flush_backlog_depth = 0, compaction_backlog_depth = 0;
        // 新增观测字段追加在末尾，保持旧版 Stats 聚合初始化顺序。
        uint64_t iterator_direct_read_calls = 0; // Iterator 直接文件读取请求数（次，进程级）
        uint64_t iterator_direct_read_bytes = 0; // Iterator 直接读取返回字节（字节，含预读窗口，进程级）
        // DB 构造期恢复时间线；只在完整打开成功后标记 available。
        bool recovery_metrics_available = false;
        uint64_t recovery_total_ns = 0;
        uint64_t recovery_manifest_ns = 0;
        uint64_t recovery_wal_scan_ns = 0;
        uint64_t recovery_wal_replay_ns = 0;
        uint64_t recovery_wal_files = 0;
        uint64_t recovery_wal_bytes = 0;
        uint64_t recovery_wal_records_scanned = 0;
        uint64_t recovery_wal_records_applied = 0;
        uint64_t recovery_sst_files = 0;
                uint64_t recovery_sst_bytes = 0;
        // 区分 disabled 与 enabled_no_samples；否则全零计时字段无法判定是否启用。
        bool write_path_stats_enabled = false;
    };

    // 执行期完整性检查的范围。可按位组合。kFull 只表示下面三种检查都跑完，
    // 不表示外部参考模型、obsolete WAL 或独立 MemTable 实现已被证明。
    enum class IntegrityMode : uint32_t {
        kNone = 0,
        kLiveSst = 1u << 0,   // 固定 Version 的 live SST 物理扫描
        kRecovery = 1u << 1,  // CURRENT / MANIFEST 锚点 / 仍需重放的 WAL
        kReadPath = 1u << 2,  // 同一快照上 Iterator、Seek、Get、MultiGet、前缀迭代
        kFull = (1u << 0) | (1u << 1) | (1u << 2),
    };

    constexpr IntegrityMode operator|(IntegrityMode a, IntegrityMode b) noexcept {
        return static_cast<IntegrityMode>(
            static_cast<uint32_t>(a) | static_cast<uint32_t>(b));
    }

    constexpr bool HasIntegrityMode(IntegrityMode set, IntegrityMode bit) noexcept {
        return (static_cast<uint32_t>(set) & static_cast<uint32_t>(bit)) != 0;
    }

    // 完整性扫描结果。modes_completed 只标记被请求且成功完成的模式；
    // 失败/被打断时报告仍填充中断前已完成的部分进度（计数不构成全覆盖证明，
    // B15 契约），并给出第一错误定位（first_error_*）。
    // external_reference_model_checked / memtable_isolated_checked /
    // obsolete_wal_checked 为 false 时，对应内容没有被本次调用证明。
    struct IntegrityReport {
        uint64_t sst_files_checked = 0;
        uint64_t data_blocks_checked = 0;
        uint64_t meta_sst_files = 0;
        uint32_t modes_requested = 0;
        uint32_t modes_completed = 0;
        uint64_t wal_segments_checked = 0;
        uint64_t wal_durable_records = 0;
        uint64_t wal_unconfirmed_bytes = 0;
        uint64_t manifest_uncommitted_tail_bytes = 0;
        uint64_t keys_crosschecked = 0;
        uint64_t pinned_sequence = 0;
        uint64_t manifest_last_sequence = 0;
        uint64_t wal_generation_low = 0;
        uint64_t wal_generation_high = 0;
        bool external_reference_model_checked = false;
        bool memtable_isolated_checked = false;
        bool obsolete_wal_checked = false;
        // B15: 完成全量扫描的 live SST 字节数（按 MANIFEST file_size 累加，
        // 只计 ValidateFullIntegrity 成功的文件）。
        uint64_t sst_bytes_scanned = 0;
        // B15: 完成重放核对的 WAL 段字节数（按段实际文件大小累加）。
        uint64_t wal_bytes_scanned = 0;
        // B15: 被固定 Version 的身份标识——扫描时 MANIFEST 文件号 + 该
        // Version 的 live SST 总数（Version 无序号 id，用此组合定位布局）。
        uint64_t version_manifest_number = 0;
        uint64_t version_file_count = 0;
        // B15: 第一错误定位。first_error_offset 为文件内字节偏移（SST 物理
        // 损坏可精确到块/区段起点）；错误无法定位到具体文件字节时（Version
        // 元数据/恢复依赖类错误）file 为空、offset 为 0，message 仍记录。
        bool first_error_found = false;
        uint64_t first_error_offset = 0;
        std::string first_error_file;
        std::string first_error_message;
    };

    // B14: 完整性扫描的时限与取消。timeout_ms=0 表示不限时；cancel 为外部
    // 原子标志，置位后扫描在下一个检查点返回 IOError（scan cancelled）。
    // 检查点粒度：每张 live SST 前、每个 WAL 段核对/重放前、读路径互证每
    // 128 键批；单次块读取/单段 WAL 重放内部不可抢占，超时返回 IOError
    // （scan timed out）。两者都不得把未完成的扫描记成通过。
    struct IntegrityScanOptions {
        uint64_t timeout_ms = 0;
        const std::atomic<bool>* cancel = nullptr;
    };

    // LSM-Tree KV 引擎。同一 db_path 进程间（LOCK 文件）+ 进程内（路径登记）
    // 双重互斥，只允许一个实例。公有读写接口均可多线程并发调用。
    class DB {
    public:
        // 功能: 建目录 → 取 LOCK → 校验选项 → Recover(MANIFEST) → 按代际重放
        // WAL → 建活跃 WAL/memtable → 发布首个 SuperVersion → 启动线程池与后台线程。
        // 参数: opt 配置（按值收走）。失败抛 std::runtime_error / invalid_argument，
        // 不留半开状态（栈上析构释放已取得的文件锁）。
        // 线程安全: 构造须单线程完成后再共享。
        explicit DB(Options opt);
        // B.6 功能: 以只读方式打开既有库，返回可读快照实例（失败抛异常）。
        // 原理: 不取 LOCK、不登记进程内互斥（可与同目录读写实例并存）、不建目录、
        //   不开活动 WAL、不启动后台线程；恢复全程零文件改动（MANIFEST/WAL 尾部
        //   半写一律拒开，绝不修复/截断）。Put/Delete/Write/Flush/Compact 返回
        //   IOError("database is read-only")；Get/GetStats 正常可用。
        // 参数: opt 配置（按值收走）；db_path 必须指向已存在的库目录。
        // 线程安全: 构造须单线程完成后再共享；读接口可并发。
        static std::unique_ptr<DB> OpenReadOnly(Options opt);
        // WAL-D2 功能: 把 legacy 库（MANIFEST 无 WAL tracking 标记）显式迁移到
        // MANIFEST 跟踪协议，返回迁移后的可写实例（失败抛异常，不留半开状态）。
        // 原理: 等价于置 opt.migrate_legacy_wal_tracking=true 后打开——重放
        //   legacy WAL、事务提交 tracking 标记与 legacy cutoff、新建 tracked
        //   代际；迁移是一次性的，完成后普通 Open 即可正常打开。
        // 契约: 普通读写 Open 对含数据的 legacy 库一律 fail-closed 拒开
        //   （提示调用本接口），绝不隐式迁移；只读打开不受影响（零文件改动）。
        //   已启用 tracking 的库调用本接口等价普通 Open（幂等，无副作用）。
        // 线程安全: 构造须单线程完成后再共享；迁移期间独占目录锁。
        static std::unique_ptr<DB> MigrateLegacyWalTracking(Options opt);
        // 功能: 置 shutdown → join 后台线程 → 关线程池 → 尽力 final flush +
        // compact → RAII 释放目录锁与进程内登记。
        // 生命周期契约: 调用方必须先结束所有前台读写，并销毁由 NewIterator /
        // NewPrefixIterator 创建的全部迭代器，再销毁 DB。迭代器持有 SuperVersion；
        // VersionManager 析构要求不存在在途读者，不能让迭代器跨越 DB 生命周期。
        // 注意: 析构 noexcept，一切异常吞掉只打日志；db_path 被外部删除或
        // commit 状态不确定时跳过 final flush（避免制造 IOError 噪声）。
        ~DB();

        // 功能: 写入一条 KV。原理: 包装成单条批走 WriteInternal（P1-7 统一路径）。
        // 参数: key/value 原始字节。返回: OK / IOError（背压期 shutdown、盘错等）。
        // 线程安全: 可并发；WAL 组提交自动聚合并发写者。
        // 旧签名等价 WriteOptions{}（持久化口径完全由全局 options.sync_wal 决定）。
        Status Put(const std::string& key, const std::string& value);
        // B.2 按批 sync 重载：wo.sync=true 时本条写入返回前强制 WAL fsync，
        // 即使全局 sync_wal=false 也保证断电不丢本条；默认 false 行为同旧签名。
        Status Put(const std::string& key, const std::string& value, const WriteOptions& wo);
        // 功能: 写入删除墓碑（同 Put 路径，ValueType=kDeletion）。可并发。
        Status Delete(const std::string& key);
        // B.2 按批 sync 重载（语义同 Put 重载）。
        Status Delete(const std::string& key, const WriteOptions& wo);
        // Range Delete: 删除 [begin_key, end_key) 区间内所有 key。
        // 实现: WAL 中以 RecordType::kRangeDeletion 编码（key=begin, value=end），
        //   存入 memtable meta 区（range tombstone），flush 时写 SST meta block；
        //   读路径经 MetaIsCoveredByRangeTombstone 检查覆盖。compaction 时被
        //   range tombstone 完全覆盖的旧版本会被丢弃。
        // 线程安全: 可并发，同 Put 路径（write_mu_ 共享锁 + WAL 组提交）。
        Status DeleteRange(const std::string& begin_key, const std::string& end_key);
        // 按批 sync 重载：语义同 Put 的 WriteOptions 重载。旧的两参版本仍传
        // sync=false，持久化口径只由全局 sync_wal 决定。
        Status DeleteRange(const std::string& begin_key, const std::string& end_key,
            const WriteOptions& wo);
        // Merge: 对 key 追加一个 merge operand（累加语义由 MergeOperator 定义）。
        // 实现: WAL 中以 RecordType::kMerge 编码（key=用户键, value=operand），
        //   存入 memtable meta 区（merge operand），flush 时写 SST meta block；
        //   读路径收集基础值 + 全部 operand 后调用 MergeOperator::FullMerge。
        // 线程安全: 可并发，同 Put 路径。
        // 前提: 已调用 SetMergeOperator 设置 merge 操作符，否则返回 InvalidArgument。
        Status Merge(const std::string& key, const std::string& value);
        // 按批 sync 重载：语义同 Put 的 WriteOptions 重载。未设置 MergeOperator
        // 时返回 InvalidArgument，不会写 WAL。旧的两参版本行为不变。
        Status Merge(const std::string& key, const std::string& value, const WriteOptions& wo);
        // 设置 merge 操作符（影响后续 Merge 调用和读路径合并行为）。
        // 必须在首次 Merge 前配置；本接口不支持与其它 DB API 并发调用。
        // 首次 Merge 之前可重新配置；已创建的迭代器持有创建时捕获的算子。
        // 首次 Merge 成功后算子必须保持不变，禁止再次设置。
        void SetMergeOperator(std::shared_ptr<MergeOperator> op);
        // 整批一次 WAL 组提交：N 条记录只付一次锁/排队/批 I/O 开销。
        // 批内序列号连续递增，磁盘上的 WAL 与逐条 Put/Delete 完全一致。
        // 背压按整批判定一次；批要么全部可见、要么全部不可见。
        // 参数: batch 调用方攒好的批（只读）。返回: OK / IOError。可并发。
        // 注意: 空批直接返回 OK；WAL 失败时已分配的序列号段被跳过（空洞无害）。
        Status Write(const WriteBatch& batch);
        // B.2 按批 sync 重载：本批 sync 要求与组内其他写者取最高——同批合并
        // 落盘时任一写者要求 sync 即整批 fsync（只多不少，语义安全）。
        Status Write(const WriteBatch& batch, const WriteOptions& wo);
        // 功能: 点查。原理: SuperVersion 无锁读视图 + acquire 快照序列号（5.5），
        // 查找顺序 活跃 memtable → immutable（新→旧）→ L0（重叠，新→旧线性）→
        // L1+（无重叠层二分；重叠层按文件号降序线性，依据实际布局而非配置）。
        // 参数: key 目标键；value 出参（命中 kValue 才写）。
        // 返回: OK 命中 / NotFound 不存在或墓碑 / IOError 读盘失败。
        // 线程安全: 可并发，读路径不拿写锁（GetReadView 无全局锁，只做
        // hazard + 引用计数；用完必须 Unref）。
        // WR-D1 读己之写（默认开启）: 同线程已确认（返回 OK）的写入对本线程
        // 后续隐式读立即可见——并发批乱序完成导致连续水位暂时落后时，本调用
        // 短暂等待水位追平本线程最后确认序号；写路径冻结则返回 IOError。
        // 跨线程可见性仍以连续完成水位为准（最终一致，不保证线性一致）。
        Status Get(const std::string& key, std::string* value);
        // MultiGet: 批量点查——一次获取多个 key，共享一次 SuperVersion 视图获取、
        // hazard 发布/复核与 Ref/Unref，避免每个 key 重复做视图交接。
        // 返回与 keys 等长的结果向量（RVO 零拷贝），results[i] 对应 keys[i]。
        // 线程安全: 可并发，与 Get 相同的读路径，仅共享视图获取。
        // WR-D1: 无快照版与 Get 相同的读己之写屏障；冻结时逐 key 返回 IOError。
        std::vector<std::pair<Status, std::string>> MultiGet(
            const std::vector<std::string>& keys);
        // 快照版 MultiGet：在指定快照一致性视图下批量点查。
        std::vector<std::pair<Status, std::string>> MultiGet(
            const std::vector<std::string>& keys, const Snapshot* snap);
        // B.3 快照读重载：在指定快照的一致性视图下点查（只看 seq <= 快照值
        // 的最新记录）。snap=nullptr 与两参版完全同路径（acquire 取当前 seq）。
        // 快照期间写入/删除/flush/compaction 均不影响快照读结果（compaction
        // 按注册表保留被快照引用的旧版本）。可并发。
        Status Get(const std::string& key, std::string* value, const Snapshot* snap);
        // B.3 功能: 取一个读快照——固定当前已连续完成的序列水位（C0.1：
        // 水位以下的所有序列号均已完成 memtable 插入）并登记注册表。
        // 返回: RAII 快照句柄（shared_ptr），析构自动从注册表注销、防泄漏；
        //   无需手动释放，切勿 delete（Snapshot 对象由 shared_ptr 管理）。
        // 线程安全: 可并发；创建时与写路径用 write_mu_ 建立原子边界，
        //   并等待进行中的 compaction 完成，避免 Filter 在快照注册后丢弃其可见值。
        // WR-D1: 快照序号保证覆盖本线程已确认的全部写入（必要时短暂等待连续
        //   水位追平）；写路径冻结/关闭时抛出异常（fail-closed），不发旧快照。
        // 注意: 快照仅进程内有效（不写盘）；重开库后旧句柄不得再用于读。
        //   长期持有快照会阻止 compaction 回收对应旧版本（空间放大），
        //   用完尽快释放；GetStats().active_snapshots 可观测活跃数。
        // 用法: auto snap = db.GetSnapshot(); db.Get(k, &v, snap.get());
        std::shared_ptr<const Snapshot> GetSnapshot();
        // 功能: 强制把活跃 memtable 轮转成 immutable 并刷完整个队列（同步阻塞）。
        // 原理: RotateMemtable 后持 flush_mu_ 循环 flush，直到队列空。
        // 返回: OK / 轮转或 flush 的错误。线程安全: 可并发（flush_mu_ 串行化）。
        // WR-D6: 后台维护失败冻结态（bg_error_）下本接口不拒绝——它是显式
        //   恢复通道：瞬时故障消除后成功排空全部积压即清除冻结、恢复写准入。
        //   前台失败不置冻结（错误直接返回调用方，WAL 仍是完好持久化来源）。
        Status Flush();
        // 功能: 同步执行 compaction 直到策略选不出任务。持 compaction_mu_，
        // 与后台 compaction 互斥。返回: OK / IOError。可并发调用（锁内串行）。
        // WR-D6: 成功即清除后台维护冻结（第二条恢复通道；flush 积压仍需
        //   Flush 排空或冻结解除后的后台巡检补投）。
        Status Compact();
        // 计划 C.2: 运行期调整后台 SST 写限速（字节/秒；0=不限速）。
        // 只影响 flush/compaction 输出，不影响 WAL 前台写。可并发。
        void SetBackgroundWriteRate(uint64_t bytes_per_sec);
        // 计划 C.6: 创建 DB 级归并迭代器（全库 user key 升序范围扫描）。
        // snap 非空时按快照序列号读（一致性扫描）；nullptr 取当前连续完成
        // 水位（创建瞬间的已提交视图）。迭代器持有读视图引用，遍历期间
        // flush/compaction 不阻塞。返回 RAII 句柄（unique_ptr），析构自动释放。
        // 生命周期: 迭代器必须先于所属 DB 析构；关闭 DB 前销毁所有迭代器。
        // 线程安全: 可并发创建；单个迭代器仅一个线程使用。
        // WR-D1: 无快照创建保证覆盖本线程已确认写入（必要时短暂等待水位追平）；
        //   写路径冻结/关闭时抛出异常（fail-closed）。跨线程仍为水位语义。
        std::unique_ptr<DBIterator> NewIterator(const Snapshot* snap = nullptr);
        // 前缀迭代器：只遍历以 prefix 开头的 user key。snap 非空时使用该快照的
        // 序列上界；nullptr 时固定创建瞬间的连续完成水位（含 WR-D1 读己之写
        // 屏障，语义与 NewIterator 相同）。Seek 定位后 Next
        // 直到 Valid()=false。生命周期与线程安全同 NewIterator。
        std::unique_ptr<DBIterator> NewPrefixIterator(const std::string& prefix,
            const Snapshot* snap = nullptr);
        // ★ B.4 功能: 创建一致性检查点——把一致性点的库状态
        //   （SST + MANIFEST + CURRENT + 全部 MANIFEST-published WAL 段）落进独立目录，
        //   检查点可被 DB/OpenReadOnly 独立打开，与主库后续写删/归并/重启互不影响。
        // 原理: 关闭写入准入并排空在途写者 → Flush 固化所有先前写入 →
        //   持 compaction_mu_+flush_mu_ 冻结布局 → 同一 MANIFEST 快照捕获 WAL
        //   high-water → 全部产物（MANIFEST/CURRENT、SST 硬链接或全量复制、
        //   空 WAL 段）写入兄弟临时目录 dir + ".tmp" → SyncDir(tmp) →
        //   原子 RenameFile(tmp, dir) → SyncDir 父目录持久化目录项。
        //   原子发布（CP-02）: 构建全程目标目录不可见半成品；外部观察者
        //   要么看不到目标目录、要么看到完整可用的检查点。CURRENT 不再
        //   中途可见，只有本 API 返回 OK 才保证可独立打开。
        //   POSIX 下 fsync 持久化路径组件与内部文件项，Windows unsupported
        //   目录 flush 按 env_win.cpp best-effort 能力处理（rename 带
        //   MOVEFILE_WRITE_THROUGH），不承诺等价 POSIX fsync。
        //   硬链接共享底层数据：主库删文件只删目录项，检查点链接仍可读。
        // 参数: dir 检查点目录（不存在则由 rename 原子发布；已存在必须为空
        //   目录，发布前移除；不得等于主库目录，规范化比较）。
        // 返回: OK / IOError（只读实例、commit 不确定、I/O 失败、存在残留
        //   "<dir>.tmp" 临时目录——可能是崩溃残留，fail-closed 拒绝，须人工
        //   确认无用后删除再重试）/ InvalidArgument（空路径、目标非空、
        //   与主库同目录）。
        // 线程安全: 可并发；创建期间写入会短暂等待，确保检查点不混入 Flush 后的新 WAL
        //   metadata，也不丢失已发布 segment。检查点内容为写入准入关闭后完成 Flush 的一致性点。
        // 注意: 失败时 best-effort 清理临时目录（删除全部已建文件、移除
        //   目录、SyncDir 父目录）；失败返回后目标目录不存在（调用方预置的
        //   空目录保留原样），同一路径可直接重试。若清理自身失败残留
        //   "<dir>.tmp"，后续调用 fail-closed 拒绝，须清理后再重试。
        //   磁盘格式零变化。
        Status CreateCheckpoint(const std::string& dir);
        // 执行期完整性检查。单参数重载只做 kLiveSst，保持既有调用的范围不变。
        // 传入 IntegrityMode 时只证明被请求且成功完成的模式：
        //   kLiveSst  — 固定 Version 的 live SST（CRC、顺序、范围、Index/Meta/Bloom）。
        //   kRecovery — 只读核对 CURRENT 是否仍指向本次打开的 MANIFEST，MANIFEST
        //               文件不短于已提交长度，以及 replay floor 之上已发布 WAL 段
        //               的连续性、durable boundary 和记录序列。不截断、不删除。
        //               未启用 MANIFEST WAL tracking 时无法证明恢复依赖，返回 Corruption。
        //   kReadPath — 取一个快照，要求正向迭代严格有序且与 Seek/Get/MultiGet/
        //               前缀迭代一致。这不能发现两条路径共同跳过的键，也不是外部参考模型。
        // 不扫描 replay floor 以下的 obsolete WAL，不隔离证明 MemTable，不对照业务期望值。
        // 恢复依赖检查期间若 MANIFEST 锚点发生变化，返回 IOError 表示这次扫描被打断，
        // 不得把并发提交造成的撕裂读记成 Corruption，也不得记成通过。
        // 验证期间文件被并发回收或元数据切换导致无法完成时返回 IOError，不得当作通过。
        // B14: 三参重载可指定时限/取消（IntegrityScanOptions）；超时/取消返回
        //   IOError（消息含 "scan timed out" / "scan cancelled"）。检查点之间
        //   的单次块读取或单段 WAL 重放不可抢占，时限是软上限。
        // report 可空；B15 契约：成功时填充完整结果；失败/被打断时填充中断前
        //   的部分进度与第一错误定位（modes_completed 仍只标记完成模式，
        //   部分进度不构成通过证明）。显式昂贵操作。
        Status VerifyIntegrity(IntegrityReport* report = nullptr);
        Status VerifyIntegrity(IntegrityMode mode, IntegrityReport* report = nullptr);
        Status VerifyIntegrity(IntegrityMode mode, IntegrityReport* report,
            const IntegrityScanOptions& scan_options);
        // 用当前假阳性窗口调整后续 SSTable 的 bloom bits。后台循环也会调用。
        // 原理: FilterPolicy::Tune 按窗口 fpr ±1 bit（standard 策略为空操作），
        // 结果写 impl_->filter_telemetry_->tuned_bits（relaxed），建表时消费。
        // 线程安全: 可并发（后台与手动同时调只影响调参节奏，无正确性问题）。
        void RetuneFilter();

        // 功能: 汇总观测快照（原子计数 relaxed 读 + 短暂持锁读队列/层布局）。
        // 返回: Stats 值拷贝。线程安全: const 可并发（mutable 锁）。
        Stats GetStats() const;
        // true 不会把聚合 Stats 变成线性化快照：Stats::weakly_consistent 始终为 true。
        // 对 DB 层计时器请求 SnapshotQuiescent；WAL 子字段还要考虑独立预算刷盘 SyncLoop：
        // 只要该 jthread 仍 joinable，WAL 自身的 Duration/Histogram 就继续保持弱一致。
        // 因此必须逐字段检查 weakly_consistent、quiescent_snapshot 和
        // EstimatedTotalNsAvailable；不能仅看本参数或 Stats::weakly_consistent。
        // 调用方仍须先停止并 join 前台 worker、排空 DB 维护队列；本函数不停止后台线程。
        Stats GetStats(bool quiescent_snapshot) const;
        // D.2: 属性字符串接口——把 GetStats 等观测数据文本化，对接监控文本采集。
        // 支持的属性名:
        //   "lsm.stats"        全量计数（puts/gets/flushes/compactions/字节/背压等）
        //   "lsm.level-files"  各层文件数（L0=.. L1=.. ...）
        //   "lsm.level-bytes"  各层 SST 字节
        //   "lsm.write-path"   写路径阶段耗时、样本分母与估算可用性
        //   "lsm.compaction"   归并输入/输出字节、写放大、分层产出、冲突拦截
        //   "lsm.pending"      待归并字节估算（写停预警）
        // 返回: OK 且 *value 填文本；未知属性名返回 InvalidArgument。
        // 线程安全: const 可并发（内部走 GetStats 同一快照口径）。
        Status GetProperty(const std::string& name, std::string* value) const;
        std::string CompactionPolicyName() const;  // compaction 策略名（构造后不变）
        std::string MemTableTypeName() const;      // memtable 实现名
        // 过滤器实现名；policy 未建时按配置枚举回退。只读，可并发。
        std::string FilterKindName() const;
        // compaction I/O 模式名（pipelined/sync）；未建时返回空串。只读，可并发。
        std::string CompactionIOName() const;
        // 当前自适应 bloom 位宽（bit/key）；无遥测时回落配置初值。relaxed 只读。
        int TunedBloomBits() const;

    private:
        // C2 计时守卫：compaction_mu_ 持有时长（临界区全程）。覆盖工单/
        // 前台 Compact/析构收尾；collect=false 时不取时、零开销。
        // ★ C.1 并行 Run 段的放/回锁必须经本守卫的 lk（单一所有权）：
        //   曾用第二个 unique_lock(defer_lock) 接管同一 mutex 再 unlock，
        //   外层 lk.owns_ 仍为 true，回锁后双守卫析构双重解锁 → UB
        //   （实测 ~10% 间歇 0xc0000409：unlock 抛 EPERM 从线程逃逸
        //   terminate）。UnlockForParallelRun/RelockAfterParallelRun
        //   保证任何时刻只有一个守卫自认所有者。
        struct TimedCompactionLock {
            std::unique_lock<std::mutex> lk;
            std::atomic<uint64_t>& hold_counter;
            std::atomic<uint64_t>& wait_counter;
            std::chrono::steady_clock::time_point hold_started{};
            std::chrono::steady_clock::time_point wait_started{};
            AtomicLatencyHistogram& wait_histogram;
            AtomicLatencyHistogram& hold_histogram;
            bool collect = false;
            bool holding = false;
            bool hold_sampled = false;
            bool wait_sampled = false;

            TimedCompactionLock(std::mutex& m, std::atomic<uint64_t>& hold,
                std::atomic<uint64_t>& wait, AtomicLatencyHistogram& wait_hist,
                AtomicLatencyHistogram& hold_hist, bool collect_stats)
                : lk(m, std::defer_lock), hold_counter(hold), wait_counter(wait),
                  wait_histogram(wait_hist), hold_histogram(hold_hist), collect(collect_stats) {
                if (collect) {
                    wait_started = std::chrono::steady_clock::now();
                    wait_sampled = wait_histogram.MarkEligible();
                }
                lk.lock();
                if (collect) {
                    const auto now = std::chrono::steady_clock::now();
                    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        now - wait_started).count();
                    wait_counter.fetch_add(elapsed > 0 ? static_cast<uint64_t>(elapsed) : 0,
                        std::memory_order_relaxed);
                    if (wait_sampled) wait_histogram.Record(elapsed > 0 ? static_cast<uint64_t>(elapsed) : 0);
                    hold_sampled = hold_histogram.MarkEligible();
                    hold_started = now;
                    holding = true;
                }
            }

            void FinishHoldSegment() noexcept {
                if (!collect || !holding) return;
                const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - hold_started).count();
                const uint64_t elapsed = ns > 0 ? static_cast<uint64_t>(ns) : 0;
                hold_counter.fetch_add(elapsed, std::memory_order_relaxed);
                if (hold_sampled) hold_histogram.Record(elapsed);
                hold_sampled = false;
                holding = false;
            }

            ~TimedCompactionLock() { FinishHoldSegment(); }

            void UnlockForParallelRun() {
                FinishHoldSegment();
                lk.unlock();
            }

            void RelockAfterParallelRun() {
                if (collect) {
                    wait_started = std::chrono::steady_clock::now();
                    wait_sampled = wait_histogram.MarkEligible();
                }
                lk.lock();
                if (collect) {
                    const auto now = std::chrono::steady_clock::now();
                    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        now - wait_started).count();
                    wait_counter.fetch_add(ns > 0 ? static_cast<uint64_t>(ns) : 0,
                        std::memory_order_relaxed);
                    if (wait_sampled) wait_histogram.Record(ns > 0 ? static_cast<uint64_t>(ns) : 0);
                    hold_sampled = hold_histogram.MarkEligible();
                    hold_started = now;
                    holding = true;
                }
            }
        };

        // B.6 全量构造（私有）：read_only=true 走只读分支——跳过建目录/LOCK/
        // 进程内登记/活动 WAL/后台线程，恢复零文件改动；由公有 DB(opt) 与
        // OpenReadOnly 工厂委托调用。
        DB(Options opt, bool read_only);

        // 待刷盘的冻结 memtable 及其 WAL 代际信息。入队后内容不再变化。
        struct ImmutableMemTable {
            std::shared_ptr<MemTable> memtable;   // 冻结表（shared_ptr 让读视图可继续引用）
            uint64_t minimum_log_number = 0;      // 覆盖本表数据的最低 WAL 代际；刷完即可删更旧 WAL
            uint64_t last_sequence = 0;           // 本表最大序列号；提交 VersionEdit 时写入 MANIFEST
            // C2 计时：入队时刻（steady_clock 纪元毫秒；0=未记录，如恢复期）。
            // flush 弹出时据此累计「入队→发布」延迟，仅统计开关打开时非零。
            int64_t enqueued_ms = 0;
        };

        // 功能: 背压闸门。原理: 三档判定——immutable ≥ stop 阻塞等 flush
        //（memtable_cv_ 50ms 周期）；≥ slowdown 且 L0 达到
        // ShouldApplyWriteSlowdown 的门槛才短睡 WriteSlowdownDelayMs；
        // compaction backlog（排队+在途）≥ max_compaction_backlog 再短睡。
        // P1-5 开启时先走原子镜像快路径，无压力零锁直接放行。
        // 返回: OK 可写 / IOError（shutdown 或 commit 状态不确定）。
        // 线程安全: 可并发；慢路径持 memtable_mu_。
        Status WaitForWriteCapacity();
        // 单条与批量共用的写入主体。entries 为空时直接返回 OK。
        // 原理: 循环｛背压 → write_mu_ 共享锁 → 复查 stop 阈值（不满足则
        // 解锁重试）→ WAL Append/AppendBatch 领连续序列号 → memtable Add
        //（跳表分片锁并发 / flat 表 memtable_mu_ 串行）→ CompleteSequenceRange
        // 推进 seq_ 与连续完成水位（C0.1）→ 达阈值则解共享锁后 RotateMemtable +
        // ScheduleFlush｝。
        // 线程安全: 可并发。WAL 失败时号段记为已消耗（CompleteSequenceRange）。
        // 参数: sync 本批显式持久化要求（wo.sync）；全局 sync_wal 由 WAL
        //       构造时的 sync_ 承载，落盘判定在 WAL 内合成（预算模式不削弱
        //       显式要求）。组提交合并批内取最高要求（B.2）。
        // 单条写入不再构造临时 WriteBatch。
        Status WriteOne(RecordType type, const std::string& key, const std::string& value, bool sync);
        template <class Batch>
        Status WriteInternalT(const Batch& entries, bool sync);
        void RecordWriteOutcome(const Status& status) noexcept;
        Status WriteInternal(const std::vector<WriteBatch::Entry>& entries, bool sync);
        // 功能: 冻结活跃 memtable 入 immutable 队列，换新表与新 WAL。
        // 原理: P1-6 开启时先 rotate_mu_ 串行做「领文件号 + 建 WAL + SyncDir」
        //（不持 write_mu_，写入不陪等）；指针替换段仍持 write_mu_ 独占 +
        // memtable_mu_（跳表快路径 Add 不持锁，靠独占期无写者保证安全）。
        // 返回: OK / kBusy（他人已轮转）/ IOError。空表直接 OK。
        Status RotateMemtable();
        // 功能: 串行刷队首 immutable：建 SST → LogAndApply（AddFile L0 +
        // SetLastSequence + SetLogNumber）→ 弹队列 → 发布新 SuperVersion →
        // 清理旧 WAL → 触发 compaction。线程安全: 调用方须持 flush_mu_。
        Status FlushOldestImmutable();
        // 构建单个 immutable 的 SST。不触碰共享状态，可在锁外并行调用。
        // 参数: pending 冻结表；path 输出路径；file_number 已领文件号（仅日志用）；
        // smallest/largest 出参 internal key 边界；size 出参文件字节；
        // reader_out 出参已打开的 TableReader。失败删除半成品文件。
        // defer_sync=true 时设备落盘推迟：builder_out 返回未析构的构建器，
        // 调用方须在 LogAndApply 前对每个 builder 调 SyncAndClose（批量
        // flush 把同批文件的 FlushFileBuffers 集中执行，摊薄设备同步成本）。
        // defer_sync=false（默认）行为与历史完全一致，builder_out 可为空。
        Status BuildImmutableSst(const ImmutableMemTable& pending,
            const std::string& path, uint64_t file_number,
            std::string* smallest, std::string* largest, uint64_t* size,
            std::shared_ptr<TableReader>* reader_out,
            bool defer_sync = false,
            std::unique_ptr<TableBuilder>* builder_out = nullptr);
        // P1-4：并行构建多个 immutable 的 SST，再按队列顺序串行提交。
        // 原理: 构建是纯计算+I/O 可并行；VersionEdit 的 last_sequence/log_number
        // 必须单调、队列只能从队首弹出，故提交严格串行。任一构建失败整批
        // 放弃并删已建文件，退回串行路径重试。
        // 参数: max_builders 本批最多构建个数。调用方须持 flush_mu_。
        Status FlushImmutablesParallel(size_t max_builders, bool adaptive = false);
        // 功能: 删除代际 < minimum_log_number 的 WAL（含遗留 wal.log）。
        // 参数: minimum_log_number 仍需保留的最低代际；0 = 不清理。
        // 线程安全: flush 提交后调用（flush_mu_ 内），文件名判定无共享写。
        Status CleanupObsoleteWals(uint64_t minimum_log_number);
        // 功能: 置 flush_pending + 唤醒后台循环 + 直接尝试投递 flush 任务。可并发。
        void   ScheduleFlush();
        // 功能: PickCompaction → DoCompaction；每轮在局部 Options 副本上刷新
        // observed_write_read_ratio 并发布新 SuperVersion（impl_->opt_ 本体只读，
        // 避免与 flush 线程整拷 impl_->opt_ 竞争）。
        // C0.2: drain=true 循环到策略选不出任务（前台 Compact/析构收尾用）；
        // drain=false 只做一轮即返回（后台工单用），剩余工作经 pending 续投
        // 与后台巡检分轮消化，避免单个工单长时间独占 compaction_mu_。
        // 线程安全: 调用方须经 owner 守卫持 compaction_mu_（名字中 Locked 即指此）。
        // owner: 持锁计时守卫。C.1 并行 Run 段经 owner->lk 放/回锁——
        //   所有权始终单一（修复双重解锁 UB，见 TimedCompactionLock 注释）。
        Status CompactLocked(TimedCompactionLock* owner, bool drain = true);
        // 功能: 执行一次归并：建文件号索引（4.5）→ impl_->compaction_io_->Run 归并
        // 输出 → SyncDir → 打开输出 reader → LogAndApply → 逐出缓存并删旧文件。
        // 注意: LogAndApply 失败时保留输入输出文件（防误删已提交数据）。
        // 线程安全: 调用方须持 compaction_mu_。
        Status DoCompaction(const CompactionPolicy::Input& input);

        // C.1 并行归并任务：Prepare 在 compaction_mu_ 内收集输入 reader/快照，
        // Run 在锁外执行（多任务可并行），Commit 重新持 compaction_mu_ 串行提交。
        struct CompactionJob {
            CompactionPolicy::Input input;                  // 策略选定的任务
            std::vector<std::shared_ptr<TableReader>> readers;  // 输入读取器（保活）
            std::unordered_map<uint64_t, int> input_levels; // 输入文件号→所在层（提交 DeleteFile 用）
            Options build_opt;                              // 目标层建表选项
            std::vector<VersionEdit::FileMeta> outputs;     // Run 产物（待提交）
            uint64_t input_bytes = 0;                       // 输入字节（统计）
            Status status;                                  // Run 结果
        };
        // 功能: 收集输入 reader、注入活跃快照、派生建表选项（不执行归并）。
        // 线程安全: 调用方须持 compaction_mu_（读版本与快照注册表）。
        Status PrepareCompactionJob(const CompactionPolicy::Input& input, CompactionJob* job);
        // 功能: 锁外执行归并（impl_->compaction_io_->Run）。多任务文件集互不相交，
        //   可并行；取号回调内部短持 file_number_mu_，block cache 自身线程安全。
        // 线程安全: 不持 compaction_mu_；job 为本任务私有。
        void RunCompactionJob(CompactionJob* job);
        // 功能: SyncDir → 打开输出 reader → LogAndApply → 逐出缓存并删旧文件。
        // 注意: LogAndApply 失败保留输入输出（防误删已提交数据）。
        // 线程安全: 调用方须持 compaction_mu_（MANIFEST 提交串行）。
        Status CommitCompactionJob(CompactionJob* job);
        // C5: 采样 hybrid 读写比。hybrid_ratio_window>0 且窗口增量样本 ≥64
        //   时用短窗口增量比（负载转型及时响应），否则回退全生命周期累计比。
        //   每次采样推进窗口基线。线程安全: 调用方须持 compaction_mu_。
        double SampleWriteReadRatio();
        // 功能: 后台守护循环：bg_interval_ms 周期/被唤醒 → 检查轮转与 flush
        // 需求 → 补投 compaction → PurgeObsolete 旧读视图 → RetuneFilter。
        // 线程安全: 仅 bg_ 单线程执行；shutdown_ acquire 读控制退出。
        void   BackgroundLoop();
        // 功能: 置 compaction_pending 并尝试投递归并任务。可并发。
        void   ScheduleCompaction();
        // 功能: 投递 flush 任务（CAS flush_inflight_ 保证同时只有一个在途；
        // 尊重失败重试冷却 flush_retry_not_before_ms_）。任务完成后若还有
        // 积压则自续投。线程安全: 可并发，CAS acq_rel。
        void   ScheduleFlushWork();
        // 功能: 投递 compaction 任务（CAS compaction_inflight_ 单在途）；
        // 完成后 pending 仍置位则自续投。可并发。
        void   ScheduleCompactionWork();
        // 功能: flush 任务体：必要时先轮转 → 持 flush_mu_ → 按配置走并行/串行
        // flush；失败设置 bg_interval_ms 重试冷却。
        // 返回: true 可继续续投；false 失败/需冷却。仅 flush 池线程执行。
        bool   FlushWorkerBody();
        // 功能: compaction 任务体：清 pending → 持 compaction_mu_ →
        // CompactLocked(false) 单轮归并（C0.2）；仍有活则置 pending 续投；
        // 期间累计 flush/compaction 重叠事件。仅 compaction 池线程执行。
        void   CompactionWorkerBody();
        // 功能: 派生建表选项：按层套用 FilterPolicy::BitsForLevel（自适应按层
        // 倾斜位宽）。参数: level 目标层号。返回: Options 副本。只读，可并发。
        Options TableBuildOptions(int level) const;
        // 两参 Get 使用 pinned SuperVersion 对应的连续完成水位；显式快照 Get
        // 使用句柄固定序号。避免 seq_ 的最大完成号跨过在途批次空洞而暴露部分批。
        Status GetAtSequence(const std::string& key, std::string* value,
            uint64_t snap_seq, bool use_completed_watermark = false);
        // MultiGet 内部主体: 共享 SuperVersion 的批量点查。
        // 调用方须已通过 GetReadView 获取 sv 并在结束后 Unref。
        // 单 key 查找逻辑与 GetAtSequence 一致，但跳过 GetReadView/Unref。
        void MultiGetAtSequence(SuperVersion* sv, const std::string& key,
            std::string* value, Status* status, uint64_t snap_seq);
        // Range Delete 辅助: 返回覆盖 key 的最大 seq <= snap_seq 的 range tombstone
        // 序列号（0 = 无覆盖）。查询 memtable meta 区域 + SST meta block。
        uint64_t IsCoveredByRangeTombstone(SuperVersion* sv, const std::string& key,
            uint64_t snap_seq) const;
        // 功能: 用当前 mem/imm/version 组合新建 SuperVersion 并 Install 给
        // version_mgr_（旧视图延迟到无读者时释放）。
        // 线程安全: 名字中 Locked 指调用方须持 memtable_mu_（构造后/轮转/flush 路径）。
        bool   PublishSuperVersionLocked();
        // 为暂存的 memtable 布局安装预构建的读视图。调用方
        // 须持有 memtable_mu_；这样轮转可在其 noexcept 提交之前先发布视图。
        void   InstallSuperVersionLocked(const std::shared_ptr<MemTable>& mutable_mem,
            const std::vector<std::shared_ptr<MemTable>>& immutable_mems);
        // C0.1 功能: 登记一个批的序列号区间 [first, last] 完成（memtable 插入
        // 全部结束，或 WAL 失败记为已消耗），推进 seq_（只前进不后退）并把
        // 连续完成前缀吸收进完成水位 completed_seq_；乱序批由挂起集合补发。
        // 线程安全: 可并发；watermark_mu_ 短临界区，与 memtable_mu_/write_mu_ 独立。
        void   CompleteSequenceRange(uint64_t first, uint64_t last);
        // WR-D1: 隐式读/新建快照的读己之写屏障——等待连续完成水位追平本线程
        // 最近一次已确认写入的序号上界后输出该水位；写路径冻结/关闭时返回
        // IOError（fail-closed，绝不返回可能不含己写的旧水位）。调用方只可
        // 持读视图引用或 snapshot/write 门禁锁调用，不得持 memtable_mu_。
        Status AwaitReadYourWrites(uint64_t* watermark);
        std::atomic<uint64_t>* PrepareThreadWriteBound();
        std::atomic<uint64_t>* LookupThreadWriteBound() const noexcept;

        // Pimpl：实现细节（全部成员变量与内部状态）隐藏在 Impl 中，公共头
        // 不暴露 mutex/atomic/内部类实例，改动实现不触发用户重新编译。
        struct Impl;
        std::unique_ptr<Impl> impl_;

    public:
        // 测试钩子：在完成区间消耗 completion slot 后、发布水位前注入 bad_alloc。
        // 用于验证异常时 DB 会 fail-closed 且重开能从 WAL 恢复完整批次。
        static void FailNextCompletionRangeAfterSlotReleaseForTesting() noexcept;
        // WR-D1 测试钩子：让下一次完成登记在入口暂停（WAL 已落盘、memtable 已
        // 插入、无 WAL 内部锁），确定性制造连续水位落后于后完成的高序号批。
        // 暂停期间该写者仍持 write_mu_ 共享端——测试不得请求 Flush/轮转等独占操作。
        static void PauseNextCompletionRangeForTesting() noexcept;
        // 等待被暂停的完成登记真正进入暂停点；超时返回 false。
        static bool WaitPausedCompletionEnteredForTesting(int timeout_ms) noexcept;
        // 释放被暂停的完成登记，让其继续发布水位。
        static void ReleasePausedCompletionForTesting() noexcept;
        // Group Commit 集成测试：暂停下一次 DB durable-boundary batch callback，
        // 使测试能够在 worker 不提交 MANIFEST 的窗口内积累多个已发布 descriptor。
        static void PauseNextWalManifestBatchForTesting() noexcept;
        static bool WaitPausedWalManifestBatchEnteredForTesting(int timeout_ms) noexcept;
        static void ReleasePausedWalManifestBatchForTesting() noexcept;
        // 测试钩子：让下一次点查路径抛出 bad_alloc，验证 Get/MultiGet 错误边界与 RAII。
        static void FailNextPointReadForTesting() noexcept;
        // 仅测试用：让当前活跃 WAL 的后台同步循环以错误退出，
        // 从而使 RotateMemtable 必须检查旧 WAL 的最终状态。
        void FailActiveWalSyncLoopForTesting() noexcept;

        // 功能: immutable 已达 slowdown 阈值时，是否还要短睡。
        // 原理: 只看队列会在 flush 正常（队列常停在 2）时给每个 Put 加 1ms。
        // 与 intra-L0 同一门槛：L0 文件数 >= max(level0_trigger*2, 4) 才睡。
        // slowdown 阈值为 0 表示关闭。stop 档不走这里。
        static bool ShouldApplyWriteSlowdown(size_t immutable_count, size_t l0_files,
            size_t immutable_slowdown_threshold, int level0_trigger) noexcept {
            if (immutable_slowdown_threshold == 0) return false;
            if (immutable_count < immutable_slowdown_threshold) return false;
            const int trigger = level0_trigger > 0 ? level0_trigger : 1;
            long long gate = static_cast<long long>(trigger) * 2;
            if (gate < 4) gate = 4;
            return l0_files >= static_cast<size_t>(gate);
        }
        // 功能: slowdown 短睡毫秒。L0 越深越长，按 l0/trigger 计算，封顶 5，
        // 且不低于 write_slowdown_delay_ms（配置被调大时不被这里改短）。
        static uint32_t WriteSlowdownDelayMs(size_t l0_files, int level0_trigger,
            uint32_t configured_delay_ms) noexcept {
            const int trigger = level0_trigger > 0 ? level0_trigger : 1;
            size_t units = l0_files / static_cast<size_t>(trigger);
            if (units < 1) units = 1;
            if (units > 5) units = 5;
            uint32_t delay = static_cast<uint32_t>(units);
            if (delay < configured_delay_ms) delay = configured_delay_ms;
            return delay;
        }

    private:

        // D.1: 事件日志分发——logger 回调优先，其次 log_path 文件，皆空回退
        //   stderr（保持改造前行为）。仅事件点调用，热路径零开销。线程安全。
        void LogEvent(LogLevel level, const std::string& msg) const;
        // D.3: 后台错误通知——记 ERROR 日志 + 调 background_error_handler（若设）。
        //   回调契约：内部禁止再入 DB 写接口。不改变 commit_state_uncertain 保护态。
        void NotifyBackgroundError(const Status& st) const noexcept;

        // 原子计数集合。全部 relaxed fetch_add/load：纯观测量，不承载数据
        // 同步；热路径开销一条 lock add。字段含义与 Stats/WritePathStats 对应。
        struct AtomicStats {
            std::atomic<uint64_t> puts{ 0 };                  // 写入条数（条，含批内每条与 Delete）
            std::atomic<uint64_t> write_calls{ 0 };            // WriteInternal 请求数（次）
            std::atomic<uint64_t> write_successes{ 0 };        // 返回 OK 的写请求数（次）
            std::atomic<uint64_t> write_failures{ 0 };         // 返回非 OK 的写请求数（次）
            std::atomic<uint64_t> write_error_not_found{ 0 };
            std::atomic<uint64_t> write_error_corruption{ 0 };
            std::atomic<uint64_t> write_error_io{ 0 };
            std::atomic<uint64_t> write_error_invalid_argument{ 0 };
            std::atomic<uint64_t> write_error_busy{ 0 };
            std::atomic<uint64_t> gets{ 0 };                  // Get 调用次数（次）
            std::atomic<uint64_t> flushes{ 0 };               // 成功 flush 的 immutable 个数（个）
            std::atomic<uint64_t> compactions{ 0 };           // 成功完成的归并任务数（次）
            std::atomic<uint64_t> write_slowdowns{ 0 };       // slowdown 短睡次数（次）
            std::atomic<uint64_t> write_stops{ 0 };           // stop 阻塞次数（次）
            // 高频阶段分别维护采样分母，避免与全局写入次数的采样相位混叠。
            AtomicDurationCounter capacity_wait;
            AtomicDurationCounter capacity_mutex_wait;
            AtomicDurationCounter capacity_recheck_lock_wait;
            AtomicDurationCounter capacity_fast_check;
            AtomicDurationCounter capacity_stop_wait;
            AtomicDurationCounter capacity_slowdown_wait;
            AtomicDurationCounter capacity_compaction_backlog_wait;
            AtomicDurationCounter write_lock_wait;
            AtomicDurationCounter write_lock_hold;
            AtomicDurationCounter wal_append;
            AtomicDurationCounter memtable_lock_wait;
            AtomicDurationCounter memtable_lock_hold;
            AtomicDurationCounter memtable_add;
            AtomicDurationCounter rotation;
            // 写入准入和顺序完成水位。
            AtomicDurationCounter checkpoint_gate_wait;
            AtomicDurationCounter completion_prepare;
            AtomicDurationCounter completion_prepare_lock_wait;
            AtomicDurationCounter completion_prepare_reserve;
            AtomicDurationCounter completion_publish;
            AtomicDurationCounter completion_lock_wait;
            AtomicDurationCounter completion_lock_hold;
            AtomicDurationCounter completion_range_update;
            AtomicDurationCounter ryw_cache_miss_lock_wait;
            std::atomic<uint64_t> write_loop_attempts{ 0 };
            std::atomic<uint64_t> write_checkpoint_retries{ 0 };
            std::atomic<uint64_t> write_capacity_retries{ 0 };
            std::atomic<uint64_t> completion_range_search_steps{ 0 };
            std::atomic<uint64_t> completion_range_shifted_pairs{ 0 };
            std::atomic<uint64_t> completion_ranges_absorbed{ 0 };
            std::atomic<uint64_t> completion_range_reserves{ 0 };
            std::atomic<uint64_t> completion_range_reserved_pairs{ 0 };
            std::atomic<uint64_t> ryw_cache_hits{ 0 };
            std::atomic<uint64_t> ryw_cache_misses{ 0 };
            AtomicDurationCounter write_batch_accounting;
            AtomicDurationCounter read_your_writes_publish;
            std::atomic<uint64_t> completion_out_of_order_ranges{ 0 };
            std::atomic<uint64_t> completion_pending_ranges_peak{ 0 };
            // MemTable 内部算法阶段。
            AtomicDurationCounter memtable_key_encode;
            AtomicDurationCounter memtable_shard_lock_wait;
            AtomicDurationCounter memtable_skiplist_search;
            AtomicDurationCounter memtable_skiplist_node_create;
            AtomicDurationCounter memtable_skiplist_node_link;
            AtomicDurationCounter memtable_skiplist_random_height;
            AtomicDurationCounter memtable_skiplist_node_initialize;
            AtomicDurationCounter memtable_skiplist_node_copy;
            AtomicDurationCounter memtable_skiplist_accounting;
            AtomicDurationCounter memtable_arena_fast_allocate;
            AtomicDurationCounter memtable_arena_standard_block_allocate;
            AtomicDurationCounter memtable_arena_large_object_allocate;
            AtomicDurationCounter memtable_flat_chunk_allocate;
            std::atomic<uint64_t> arena_fast_allocations{ 0 };
            std::atomic<uint64_t> arena_fallback_allocations{ 0 };
            std::atomic<uint64_t> arena_standard_blocks{ 0 };
            std::atomic<uint64_t> arena_large_objects{ 0 };
            std::atomic<uint64_t> arena_standard_block_bytes{ 0 };
            std::atomic<uint64_t> arena_large_object_bytes{ 0 };
            std::atomic<uint64_t> arena_alignment_slack_bytes{ 0 };
            std::atomic<uint64_t> flat_chunk_bytes{ 0 };
            AtomicDurationCounter memtable_meta_lock_wait;
            AtomicDurationCounter memtable_meta_append;
            AtomicDurationCounter memtable_flat_record_append;
            AtomicDurationCounter memtable_flat_run_merge;
            AtomicDurationCounter memtable_flat_snapshot_publish;
            AtomicDurationCounter memtable_flat_index_accounting;
            std::atomic<uint64_t> skiplist_node_allocations{ 0 };
            std::atomic<uint64_t> skiplist_node_bytes{ 0 };
            std::atomic<uint64_t> skiplist_key_heap_fallbacks{ 0 };
            std::atomic<uint64_t> skiplist_search_steps{ 0 };
            std::atomic<uint64_t> skiplist_comparisons{ 0 };
            std::atomic<uint64_t> meta_records{ 0 };
            std::atomic<uint64_t> flat_chunk_allocations{ 0 };
            std::atomic<uint64_t> flat_run_merge_records{ 0 };
            // 轮转与后台投递。
            AtomicDurationCounter rotation_lock_wait;
            AtomicDurationCounter rotation_write_lock_wait;
            AtomicDurationCounter rotation_memtable_lock_wait;
            AtomicDurationCounter rotation_file_number_lock_wait;
            AtomicDurationCounter memtable_global_accounting;
            AtomicDurationCounter memtable_flat_global_accounting;
            AtomicDurationCounter write_commit_accounting;
            AtomicDurationCounter rotation_prepare;
            AtomicDurationCounter rotation_commit;
            AtomicDurationCounter flush_schedule_submit;
            AtomicDurationCounter compaction_schedule_submit;
            // 以下 WAL 细分项在轮转时从旧 WAL 收割累计；活跃 WAL 的实时值
            // 由 GetStats 现场相加，避免每次 Append 跨对象累加。
            std::atomic<uint64_t> wal_mutex_wait_ns{ 0 };     // WAL 组提交锁等待（ns，已轮转代际累计）
            std::atomic<uint64_t> wal_queue_wait_ns{ 0 };     // 跟随者 cv 等待（ns，同上）
            std::atomic<uint64_t> wal_ticket_wait_ns{ 0 };    // 等待前序编码票号（ns，同上）
            std::atomic<uint64_t> wal_cas_completion_wait_ns{ 0 }; // CAS 入队→本批完成（ns，同上）
            AtomicDurationCounter wal_group_commit_wait;
            AtomicDurationCounter wal_cas_batch_wait;
            AtomicDurationCounter wal_cas_node_acquire;
            AtomicDurationCounter wal_cas_node_recycle;
            AtomicDurationCounter wal_cas_enqueue_reserve;
            AtomicDurationCounter wal_cas_enqueue_link;
            AtomicDurationCounter wal_cas_queue_drain;
            AtomicDurationCounter wal_cas_batch_assemble;
            AtomicDurationCounter wal_io_mutex_wait;
            AtomicDurationCounter wal_batch_buffer_build;
            AtomicDurationCounter wal_prepare_write;
            AtomicDurationCounter wal_durable_boundary;
            AtomicDurationCounter wal_cas_hole_wait;
            std::atomic<uint64_t> wal_cas_hole_wait_timeouts{ 0 };
            std::atomic<uint64_t> wal_cas_hole_wait_wakeups{ 0 };
            std::atomic<uint64_t> wal_cas_pool_hits{ 0 };
            std::atomic<uint64_t> wal_cas_pool_misses{ 0 };
            std::atomic<uint64_t> wal_cas_queue_reserve_retries{ 0 };
            std::atomic<uint64_t> wal_cas_leader_contention{ 0 };
            std::atomic<uint64_t> wal_cas_batch_adaptive_skips{ 0 };
            std::atomic<uint64_t> wal_cas_completion_spin_iterations{ 0 };
            std::atomic<uint64_t> wal_cas_completion_yields{ 0 };
            std::atomic<uint64_t> wal_append_io_ns{ 0 };      // WritableFile::Append（ns，同上）
            std::atomic<uint64_t> wal_flush_to_os_ns{ 0 };    // WritableFile::Flush（ns，同上）
            std::atomic<uint64_t> wal_sync_ns{ 0 };           // WritableFile::Sync（ns，同上）
            std::atomic<uint64_t> wal_append_io_calls{ 0 };
            std::atomic<uint64_t> wal_flush_to_os_calls{ 0 };
            std::atomic<uint64_t> wal_sync_calls{ 0 };
            std::atomic<uint64_t> wal_batches{ 0 };           // WAL 批次数（批，同上）
            std::atomic<uint64_t> wal_records{ 0 };           // WAL 记录数（条，同上）
            // WAL 批次大小直方图（已轮转代际累计）：[i]=恰好 i 条的批次数（i=1..7），[8]=>=8。
            std::atomic<uint64_t> wal_batch_hist[9]{ 0 };
            std::atomic<uint64_t> background_flush_ns{ 0 };   // 后台 flush 耗时（ns）
            std::atomic<uint64_t> background_flushes{ 0 };    // 后台 flush 轮次（次）
            std::atomic<uint64_t> flush_mutex_wait_ns{ 0 };   // flush_mu_ 获取等待（ns，C2）
            std::atomic<uint64_t> flush_mutex_hold_ns{ 0 };   // flush_mu_ 实际持有区间（ns，C2）
            std::atomic<uint64_t> immutable_publish_ns{ 0 };
            std::atomic<uint64_t> compaction_mutex_wait_ns{ 0 }; // compaction_mu_ 获取等待（ns）  // immutable 入队→发布延迟（ns，C2）
            std::atomic<uint64_t> compaction_lock_hold_ns{ 0 }; // compaction_mu_ 持有时长（ns，C2）
            AtomicLatencyHistogram write_latency;
            AtomicLatencyHistogram flush_latency;
            AtomicLatencyHistogram flush_build_latency;
            AtomicLatencyHistogram compaction_latency;
            AtomicDurationCounter wal_encode;
            AtomicDurationCounter wal_metadata_commit;
            AtomicDurationCounter flush_builder_open;
            AtomicDurationCounter flush_iterate_add;
            AtomicDurationCounter flush_finish;
            AtomicDurationCounter flush_file_sync;
            AtomicDurationCounter flush_directory_sync;
            AtomicDurationCounter flush_reader_open;
            AtomicDurationCounter flush_manifest_commit;
            AtomicDurationCounter flush_publish;
            AtomicDurationCounter flush_reclaim;
            AtomicDurationCounter compaction_plan;
            AtomicDurationCounter compaction_prepare;
            AtomicDurationCounter compaction_run;
            AtomicDurationCounter compaction_input_read;
            AtomicDurationCounter compaction_merge_pipeline;
            AtomicDurationCounter compaction_output_open;
            AtomicDurationCounter compaction_output_build;
            AtomicDurationCounter compaction_output_finish;
            AtomicDurationCounter compaction_output_sync;
            AtomicDurationCounter compaction_commit;
            AtomicDurationCounter compaction_directory_sync;
            AtomicDurationCounter compaction_reader_open;
            AtomicDurationCounter compaction_manifest_commit;
            AtomicDurationCounter compaction_reclaim;
            std::atomic<size_t> immutable_memtables_peak{ 0 };  // 队列峰值（个）；CAS 循环取 max
            std::atomic<uint64_t> user_write_bytes{ 0 };      // 用户 key+value 字节累计（字节）
            std::atomic<uint64_t> flush_bytes{ 0 };           // flush 输出字节（字节）
            std::atomic<uint64_t> compaction_input_bytes{ 0 };   // 归并输入字节（字节）
            std::atomic<uint64_t> compaction_output_bytes{ 0 };  // 归并输出字节（字节）
            // 按目标层分解的归并产出/任务数（写放大治理观测）。固定 16 槽
            //（max_levels 默认 7；越界层号钳到末槽，纯观测不影响正确性）。
            static constexpr size_t kLevelStatSlots = 16;
            std::atomic<uint64_t> compaction_output_by_level[kLevelStatSlots]{};
            std::atomic<uint64_t> compaction_tasks_by_level[kLevelStatSlots]{};
            std::atomic<uint64_t> overlap_events{ 0 };        // flush/compaction 重叠事件（次）
            AtomicLatencyHistogram flush_mutex_wait_latency;
            AtomicLatencyHistogram flush_mutex_hold_latency;
            AtomicLatencyHistogram compaction_mutex_wait_latency;
            AtomicLatencyHistogram compaction_mutex_hold_latency;
            // 仅构造期单线程写入，DB 构造成功后只读。
            bool recovery_metrics_available = false;
            uint64_t recovery_total_ns = 0;
            uint64_t recovery_manifest_ns = 0;
            uint64_t recovery_wal_scan_ns = 0;
            uint64_t recovery_wal_replay_ns = 0;
            uint64_t recovery_wal_files = 0;
            uint64_t recovery_wal_bytes = 0;
            uint64_t recovery_wal_records_scanned = 0;
            uint64_t recovery_wal_records_applied = 0;
            uint64_t recovery_sst_files = 0;
            uint64_t recovery_sst_bytes = 0;
        };

    };

} // namespace lsm
