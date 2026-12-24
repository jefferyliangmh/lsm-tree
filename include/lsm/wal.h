// ============================================================================
// 文件：wal.h —— 预写日志（WAL）接口：崩溃恢复保障 + 多线程组提交
//
// 职责：所有写入先落 WAL 再进 memtable；进程崩溃后由 Recover() 重放。
// 核心设计：leader/follower 组提交——多个写者的记录合并成一次 Append/Sync，
// 把「每条一次 fsync」摊薄成「每批一次 fsync」，是高并发写吞吐的关键。
// 磁盘格式：v2 记录（常量见 wal.cpp），格式禁改，test_p1 逐字节守护。
// ============================================================================
#pragma once
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "lsm/crc32c.h"
#include "lsm/metrics.h"
#include "lsm/internal_key.h"
#include "lsm/options.h"
#include "lsm/status.h"
#include "lsm/env.h"
#include "lsm/write_batch.h"
#include "lsm/mpsc_queue.h"
#include "lsm/wal_completion.h"

namespace lsm {

    // CAS 自适应聚批策略的纯判定函数：不读取时钟、不访问共享状态，
    // 便于对临界条件做确定性单测。
    // 旧模式（adaptive=false）必须保留原固定窗口语义；自适应模式下，
    // 显式 sync 请求不额外等待，仅在活跃写者数严格超过硬件并发数时等待。
    namespace wal_internal {
        // iteration 从 1 开始；预算内继续 CpuRelax，预算耗尽后让出 CPU。
        // budget=0 表示每次未完成轮询都 yield，不做自旋。
        inline bool ShouldCpuRelaxForCasCompletion(uint64_t iteration,
            uint32_t spin_budget) noexcept {
            return iteration < spin_budget;
        }

        inline bool ShouldWaitForCasBatch(bool adaptive, bool sync_requested,
            uint64_t active_writers, uint32_t hardware_threads) noexcept {
            if (!adaptive) return true;
            if (sync_requested) return false;
            const uint64_t concurrency_limit = hardware_threads == 0 ? 1 : hardware_threads;
            return active_writers > concurrency_limit;
        }
    } // namespace wal_internal

    // WAL 记录：u32 len | u32 crc32c | payload
    // payload：u8 marker | u8 version | u8 type | u64 seq | u32 klen | u32 vlen | key | value
    //
    // GroupCommit：
    //   - 每个写者领取票号后在锁外编码（CRC + 字节拼装移出 mu_ 临界区），
    //     再按票号顺序把字节接进 active_buf_（append_ticket_）。这样 CRC
    //     可并行，WAL 字节顺序仍与序列号一致。
    //   - 第一个到达者成为 Leader，取走已经接好的整批做一次 Append + 可选 Sync。
    //     只发布 append_ticket_ 以前的票号，锁外还在编码的写者不算进这批。
    //   - Leader 完成后推进 flushed_ticket_ = batch_max_ticket
    //   - 等待者直到 flushed_ticket_ >= 自己的票号才返回
    //
    // 等待路径（已收敛为单一 condition_variable）：等待者持 mu_ 睡在 cv_，
    // 被 notify_all 唤醒后重新抢 mu_ 复查票号。原 spin_ns>0 的「自旋 +
    // atomic::wait」路径已删除（阶段 1 简化），spin_ns 字段保留仅作兼容。
    class WAL {
    public:
        // 恢复重放用的一条逻辑记录（已从磁盘字节解码）。
        struct Record {
            uint64_t    sequence = 0;   // 全局序列号：决定同 key 多版本的新旧
            RecordType  type;           // 写记录类型（见 write_batch.h 的 RecordType）
            std::string key;            // 用户键
            std::string value;          // 值；墓碑时为空
        };

        // 写路径分段耗时统计（仅 collect_write_path_stats=true 时累计）。
        // 用途：定位写瓶颈在抢锁、排队、Append 还是 Sync。
        struct WriteStats {
            uint64_t mutex_wait_ns = 0;   // 等待组提交锁 mu_ 的累计纳秒
            uint64_t queue_wait_ns = 0;   // 传统组提交 follower 在 cv 上等待票号发布的时间
            uint64_t ticket_wait_ns = 0;  // 等待前序编码者释放 append_ticket_ 的时间（自旋+cv）
            uint64_t cas_completion_wait_ns = 0; // CAS 写者从入队到本批完成的时间；与 Append/Sync 重叠
            uint64_t append_io_ns = 0;    // 文件 Append 系统调用累计纳秒
            uint64_t flush_to_os_ns = 0;  // WritableFile::Flush：排空用户态缓冲到 OS（ns）
            uint64_t sync_ns = 0;         // 活跃 WAL 数据段 WritableFile::Sync；不含空预建段初始化（ns）
            uint64_t batches = 0;         // leader 实际刷盘批次数
            uint64_t records = 0;         // 累计入队记录条数
            uint64_t segment_dirs = 0;    // 预算换段时的目录同步次数（不是每段一次）
            // 批次大小直方图：hist[i] = 恰好 i 条的批次数（i=1..7），
            // hist[8] = 条数 >= 8 的批次数。用于跟踪组提交聚合度，确认
            // 「每批 1 条、批次数 ≈ 记录数」的未聚合现象。
            uint64_t batch_size_hist[9] = { 0 };
            // 追加在末尾以保持既有聚合初始化的字段顺序。
            uint64_t sync_calls = 0;       // 实际 Sync 调用次数（用于确定性验证预算刷盘）
            DurationSnapshot encoding;     // 编码与 CRC 阶段，含锁内/锁外编码
            DurationSnapshot group_commit_wait; // legacy leader 主动聚批窗口；与 follower 等待重叠
            DurationSnapshot metadata_commit; // durable boundary/segment 发布到 MANIFEST 的阶段
            uint64_t append_io_calls = 0;   // WritableFile::Append 调用尝试数（包括失败）
            uint64_t flush_to_os_calls = 0;  // WritableFile::Flush 调用尝试数（包括失败）
            DurationSnapshot cas_batch_wait; // CAS leader 主动聚批窗口；与批完成等待重叠
            DurationSnapshot cas_hole_wait;
            uint64_t cas_hole_wait_timeouts = 0;
            uint64_t cas_hole_wait_wakeups = 0;
            // CAS 入队拆分：节点分配/复用、tail 预留 CAS、next 链接发布、消费者 drain。
            DurationSnapshot cas_node_acquire;
            DurationSnapshot cas_node_recycle;
            DurationSnapshot cas_enqueue_reserve;
            DurationSnapshot cas_enqueue_link;
            DurationSnapshot cas_queue_drain;
            DurationSnapshot cas_batch_assemble;
            // 两条 WAL 写路径共用的 I/O 锁、复用缓冲组装、磁盘预分配与 durable boundary。
            DurationSnapshot io_mutex_wait;
            DurationSnapshot batch_buffer_build;
            DurationSnapshot prepare_write;
            DurationSnapshot durable_boundary;
            uint64_t cas_pool_hits = 0;
            uint64_t cas_pool_misses = 0;
            uint64_t cas_queue_reserve_retries = 0;
            uint64_t cas_leader_contention = 0;
            uint64_t cas_batch_adaptive_skips = 0; // 自适应判断后未执行聚批窗口的 leader 次数
            uint64_t cas_completion_spin_iterations = 0; // 实际执行 CpuRelax() 的轮数，不含 yield。
            uint64_t cas_completion_yields = 0;
        };

        struct MetadataCallbacks {
            // 0 表示旧版/未跟踪的 WAL。代际轮转（RetireGeneration）需要
            // 由权威 MANIFEST 拥有的非零身份。
            uint64_t generation;
            std::function<Status(uint32_t first_segment, uint32_t last_segment)> publish_segments;
            std::function<Status(uint32_t segment, uint64_t durable_size, uint64_t last_sequence)> durable_boundary;
            // 新流水线：在 WAL Sync 前预约 bounded descriptor；Reservation 由 WAL 持有，
            // Sync 成功后在 ordinal 线性化区间内无失败发布。
            std::function<Status(WalBoundaryQueue::Reservation*)> reserve_boundary;
            // StopAndSync/RetireGeneration 等待本代际所有预留、排队及 in-flight descriptor。
            std::function<Status(uint64_t generation)> wait_generation_drained;

            MetadataCallbacks() noexcept : generation(0) {}
            // 保留原有的双回调花括号初始化形式。
            MetadataCallbacks(
                const std::function<Status(uint32_t, uint32_t)>& publish,
                const std::function<Status(uint32_t, uint64_t, uint64_t)>& boundary)
                : generation(0), publish_segments(publish), durable_boundary(boundary) {}
            MetadataCallbacks(uint64_t generation_id,
                const std::function<Status(uint32_t, uint32_t)>& publish,
                const std::function<Status(uint32_t, uint64_t, uint64_t)>& boundary)
                : generation(generation_id), publish_segments(publish),
                  durable_boundary(boundary) {}
        };

        // 新代际由调用方（DB）在外部写路径锁之外预先创建并完成 MANIFEST
        // kCreate（见 DB::CreateTrackedWalGeneration），随后交给 RetireGeneration
        // 退役旧代际并接管新代际。这样「建新房」不与写者抢锁，「关门换锁」才阻塞。

        // 写路径调优开关。默认全 0/false，行为与改造前逐字节一致。
        struct Tuning {
            // 已废弃：原「自旋 + atomic::wait」等待路径已删除（阶段 1 简化），
            // 此字段保留仅为兼容旧的调优配置，不再影响等待行为。
            uint32_t spin_ns = 0;
            // true 时记录直接就地编码进批缓冲，消除 payload/record/concat
            // 三次堆分配与三次 memcpy。输出字节与 false 时完全相同。
            bool     direct_encode = false;
            // > 0 时用用户态缓冲聚合小批写入，减少系统调用次数。
            // Sync 前必定排空缓冲，落盘语义与 0 时一致；WAL 字节完全相同。
            size_t   write_buffer_bytes = 0;
            // > 0 时不在每次提交里 fsync，改由后台线程至少每隔这么多微秒刷一次。
            // 0 且 bytes_per_sync = 0：sync=true 仍是返回前刷盘（旧语义）。
            uint32_t sync_interval_us = 0;
            // > 0 时未刷盘字节达到该值，后台线程立即刷盘。
            size_t   bytes_per_sync = 0;
            // > 0 且确有第二个写者在路上时，leader 刷盘前最多等待这么多微秒；
            // 自适应：按 1µs 片轮询，队列连续 ≈2µs 无新增即提前带队（停增即止）。
            uint32_t group_commit_us = 0;
            // > 0 时按该粒度预分配 WAL 盘区（不改变逻辑长度）。
            size_t   preallocate_bytes = 0;
            // true 时 WAL 走「无锁 CAS leader + 写者锁外编码 + leader 批量 append」
            //（A/B 开关 LSM_WAL_CAS，默认关）。写者 fetch_add seq 后编码入队，
            // CAS 竞争 leader 批量按 seq 排序刷盘，消除 mu_ 锁与 ticket 等待。
            bool     cas_leader = false;
            // CAS 路径聚批窗口（微秒）：leader 拿权后微自旋等更多写者入队，
            // 批大 → 刷盘/交接次数少（云端批小 1.8 条时批固定开销主导）。
            // 0=关（默认，就绪即刷）。自适应：按 1µs 片轮询队列序号，
            // 连续 ≈2µs 无新写者即提前带队（停增即止）。
            uint32_t cas_batch_us = 0;
            // WAL 高频阶段采样间隔；0=只统计 eligible，1=全量，N=每个生产者槽位独立采样。
            // 多线程真实样本数按各槽位汇总；eligible 总数准确，采样率报告实际 sampled/eligible。
            // 置于原字段之后，保持既有聚合初始化参数顺序。
            uint32_t stats_sample_every = 1;
            // 自适应：仅 writer admission count 超过硬件并发数才执行 CAS 聚批。
            // 追加于末尾，保持旧版 Tuning 聚合初始化字段顺序。
            bool cas_batch_adaptive = false;
            // CAS follower 等待完成时允许执行的 CpuRelax 轮数预算；0=立即 yield，默认 4000。
            // 追加于末尾，保持旧版 Tuning 聚合初始化字段顺序。
            uint32_t cas_completion_spin_iterations = 4000;
        };

        // 三个构造重载逐级委托到最全版本。sync=true 时每批 Append 后 fsync。
        // 打开失败不抛异常：错误记入 open_status_，后续写入直接返回该错误。
        WAL(std::string path, bool sync, uint64_t initial_sequence = 1);
        WAL(std::string path, bool sync, uint64_t initial_sequence,
            bool collect_write_path_stats);
        WAL(std::string path, bool sync, uint64_t initial_sequence,
            bool collect_write_path_stats, const Tuning& tuning);
        // B.6 只读重放构造：read_only=true 时完全不打开写句柄（NewAppendableFile
        // 是 OPEN_ALWAYS，会在只读场景下创建/改动 WAL 文件），file_ 保持空，
        // 后续任何写入被既有 "!file_" 守卫拒绝；仅供 DB::OpenReadOnly 重放使用。
        WAL(std::string path, bool sync, uint64_t initial_sequence,
            bool collect_write_path_stats, const Tuning& tuning, bool read_only,
            MetadataCallbacks metadata_callbacks = {});
        ~WAL();

        // 单条写入：内部走与 AppendBatch 相同的组提交协议。
        // sequence 非空时返回本条分配到的全局序列号。
        // sync=true 时本条强制返回前 fsync——即使开了预算刷盘也不降级
        // （预算只放宽全局 sync 的等待方式，不削弱显式要求）；默认 false 跟随全局。
        Status Append(const std::string& key, const std::string& value, RecordType type,
            uint64_t* sequence = nullptr, bool sync = false);

        // 整批一次入队、一个票号、一次 I/O。批内序列号连续递增，
        // first_sequence 返回批内第一条的序列号。
        // sync=true 时本批强制返回前 fsync（预算模式下同样不降级）；
        // 默认 false 跟随全局。组提交合并多批时，批内任一批要求 sync 则
        // 整批 fsync（pending_sync_ 累积）。
        Status AppendBatch(const std::vector<WriteBatch::Entry>& entries,
            uint64_t* first_sequence = nullptr, bool sync = false);

        // 崩溃恢复：全量读 WAL，逐条校验 CRC 与格式，解码进 records。
        // last_sequence 是 SST 中已持久化的最大序列号（legacy 记录据此续号）。
        // mode 选择恢复策略（默认 kTolerateCorruptedTail，与既有行为逐字节一致）：
        //   kTolerateCorruptedTail：尾部半写截断后重开追加句柄；中部损坏报 Corruption。
        //   kAbsoluteConsistency：尾部半写也报 Corruption，不截断、拒绝打开。
        //   kPointInTime：遇任何损坏停在最后一个完整记录处，截断文件、置 *stopped_early，
        //     返回 OK（已恢复序列号推进到最大值，供上游据此丢弃更晚代际并续传）。
        // stopped_early 可为 nullptr；非空时在"因损坏提前停止/截断"时置 true。
        // B.6 read_only=true：只解析、绝不改动文件——需要截断的情形只置
        //   *stopped_early；quiet=false 时打审计日志，quiet=true 时不打印。
        //   静默只影响日志，不改变截断、错误或已解析记录。默认 quiet=false，
        //   打开路径的日志行为保持不变。
        Status Recover(uint64_t last_sequence, std::vector<Record>* records,
            WalRecoveryMode mode = WalRecoveryMode::kTolerateCorruptedTail,
            bool* stopped_early = nullptr, bool read_only = false,
            uint64_t durable_size = 0, uint64_t durable_last_sequence = 0,
            bool quiet = false);
        // 便捷重载：忽略错误、从 0 续号，仅供测试/工具使用。
        std::vector<Record> Recover();
        // 抬高下一序列号（只增不减），恢复后由 DB 对齐 SST 与 WAL 的号段。
        void SetNextSequence(uint64_t sequence);
        // 打开文件时的错误（构造不抛异常，调用方须检查）。
        const Status& OpenStatus() const noexcept { return open_status_; }
        uint64_t Generation() const noexcept { return metadata_callbacks_.generation; }
        // 代际轮转（Q3 收敛后的唯一退役入口）：关闸排空 → StopAndSync 最终同步
        // 当前代际 → 深度校验 next → 旧对象 fail-closed（stopped_）。next 须为调用方
        // 已创建并完成 MANIFEST kCreate 的新代际（非空）；成功/失败后 next 均保留在
        // 出参中（成功=已校验可接管，失败=调用方负责 reset）。旧代际不被 obsolete 或
        // 删除，须等上层推进 replay floor 后回收。RetireGeneration、next 的
        // unique_ptr 替换与所有 WAL 写调用必须受同一 owner 写路径锁保护。
        Status RetireGeneration(std::unique_ptr<WAL>* next,
            uint64_t* retired_generation);
        // 停止后台预算同步工作线程，等待其最终 Sync，
        // 并返回粘性 I/O 状态。DB 轮转在淘汰旧 WAL 代际之前
        // 必须检查该结果；析构函数无法报告错误。
        // 工作线程完成 join 后，该操作是幂等的。
        Status StopAndSync();

        // 测试钩子：注入后台同步线程异常，验证异常退出仍执行最终 Sync，
        // 且 StopAndSync 能观察到粘性错误。即使线程因 stop 抢先退出循环，
        // 这次注入也不会被丢掉。
        void FailSyncLoopForTesting() noexcept {
            fail_sync_loop_for_testing_.store(true, std::memory_order_release);
            sync_cv_.notify_all();
        }

        bool SyncThreadFailedForTesting() const noexcept {
            return sync_thread_failed_.load(std::memory_order_acquire);
        }

        // B18 测试钩子（进程级一次性）：让下一次 durable-boundary 元数据提交
        // 在回调前暂停。已核实四个调用点（CAS leader / SyncFileInPlace /
        // SealActiveSegment / FlushBatch）调用 CommitDurableBoundary 时均已
        // 释放 mu_/io_mu_，暂停不会阻塞其他写者或持内部锁。用于确定性制造
        // 「后封口的段先提交边界、前封口的段迟到提交」的乱序回调时序。
        static void PauseNextDurableBoundaryCommitForTesting() noexcept;
        // 等待被暂停的提交真正进入暂停点；超时返回 false。
        static bool WaitPausedDurableBoundaryEnteredForTesting(int timeout_ms) noexcept;
        // 释放被暂停的提交。必须在 StopAndSync/析构之前调用，否则后台线程
        // 停在暂停点导致 join 挂起。
        static void ReleasePausedDurableBoundaryForTesting() noexcept;

        // 本轮 WAL 累计写入字节数（新代际从 0 起），DB 据此触发轮转。
        uint64_t BytesWritten() const noexcept {
            return bytes_.load(std::memory_order_relaxed);
        }
        // 读取写路径分段统计快照（relaxed 读，允许轻微滞后）。
        WriteStats GetWriteStats() const noexcept;
        // true 仅在没有后台预算刷盘 SyncLoop 生产者时才对 WAL 计时字段置静止标志；
        // 若 SyncLoop 的 jthread 仍 joinable，WAL 子字段继续保持 weakly_consistent。
        WriteStats GetWriteStats(bool quiescent_snapshot) const noexcept;

    private:
        Status CommitSegmentRange(uint32_t first_segment, uint32_t last_segment);
        Status CommitDurableBoundary(uint32_t segment, uint64_t durable_size, uint64_t last_sequence);
        // Q3: 验证 next 是一个可接管的新代际——generation 严格递增、canonical
        // 路径、空文件、配置一致、序列号不重叠（new_start >= old_next_sequence）。
        bool ValidateReplacement(const WAL& next, uint64_t old_generation,
            uint64_t old_next_sequence) const;

        // 每个 Legacy 逻辑写者的栈上等待状态。该指针只在写者尚未越过
        // flushed_ticket_ 时由 mu_ 保护；leader 发布 ticket 前先写入共享 token。
        struct LegacyTicketWaiter {
            bool wait_boundary = false;
            std::shared_ptr<WalGroupCompletion> completion;
        };

        // 待刷盘队列元素：一条（或一整批拼接的）编码字节 + 领取的票号。
        struct PendingWrite {
            std::string record;   // 仅 legacy 编码路径使用
            uint64_t    ticket;   // 票号：刷盘进度以「票号 < 水位」判定完成
            uint64_t    last_sequence; // 本队列元素最后一条真实编码记录的序列号
            LegacyTicketWaiter* waiter = nullptr;
        };

        // CAS leader 快速路径的队列节点：一条编码好的记录 + 序列号。
        struct CasNode {
            uint64_t    seq = 0;
            std::string record;   // 编码后的字节（含 CRC + 长度前缀）
            bool        sync = false;
            std::atomic<bool> done{ false };
            bool        ok = false;
            bool        wait_boundary = false;
            std::shared_ptr<WalGroupCompletion> completion;
            // 编码失败（通常是内存不足）：序列号已经取走，必须入队占位，
            // 否则 leader 会永远等这个空洞，所有写者卡死。占位记录不落字节。
            bool        abandon = false;
            // 引用计数：写者从 AcquireCasNode 获得节点时持有 1 个引用，
            // 消费者 drain 时 +1；双方释放各 -1。归零后才进入有界复用池
            //（池满或池操作异常时 delete），避免 done 读取与释放之间的 UAF。
            std::atomic<int> ref{ 1 };
        };

        // leader 专用：把整批字节一次 Append + 可选 Sync。在 mu_ 外执行。
        // direct_buf 非空=就地编码路径（字节已拼好）；否则拼接 batch 各记录。
        // batch_sync=本批有写者显式要求 fsync：无条件返回前 Sync；
        // 全局 sync_ 仅在未开预算时才逐批 Sync（预算模式交后台封口刷盘）。
        Status FlushBatch(const std::vector<PendingWrite>& batch,
            const std::string* direct_buf, bool batch_sync, uint64_t last_sequence,
            const std::vector<LegacyTicketWaiter*>* direct_waiters = nullptr);
        Status ReserveDurableBoundary(WalBoundaryQueue::Reservation* reservation);
        void PublishDurableBoundaryLocked(WalBoundaryQueue::Reservation* reservation,
            uint32_t segment, uint64_t durable_size, uint64_t last_sequence) noexcept;
        Status WaitLegacyBoundary(LegacyTicketWaiter& waiter);
        Status WaitCasBoundary(const std::shared_ptr<WalGroupCompletion>& completion,
            bool wait_boundary);
        // 多写者且本批真要 fsync 时，短暂放开锁让跟随者入队，再合并成一次刷盘。
        void MaybeGather(std::unique_lock<std::mutex>& lk, uint64_t my_ticket);
        void SyncLoop();
        void SealActiveSegment();
        void SyncFileInPlace();
        void FinalSync();
        Status PrepareNextSegment();
        Status AdoptWritable(std::unique_ptr<WritableFile>* slot,
            std::unique_ptr<WritableFile> raw);
        std::string SegmentPath(uint32_t index) const;
        // 就地把一条 v2 记录编码进 buf 末尾（先占 8 字节头，回填 len/crc）。
        static void EncodeRecord(std::string* buf, uint64_t sequence, RecordType type,
            const std::string& key, const std::string& value);
        // 等到 append_ticket_ == my_ticket。调用前必须持有 lk，返回时仍持有。
        // 已经轮到自己则立即返回；否则先放开锁 pause 自旋，再睡到条件变量上。
        void WaitAppendTurn(std::unique_lock<std::mutex>& lk, uint64_t my_ticket);
        // CAS leader 快速路径：写者锁外编码 + 无锁入队 + CAS 竞争 leader 批量 append。
        Status AppendCasLeader(const std::string& key, const std::string& value,
            RecordType type, uint64_t* sequence, bool sync);
        void DrainCas();
        // 等待者在 leader 释放后协助接管，避免队列非空但无人 drain。
        void TryHelpCasLeader() noexcept;
        // WR-D4：DrainCas 异常守卫——完成在途节点、置 sticky、防 leader 卡死。
        void DrainCasGuarded() noexcept;
        using CasQNode = MpscQueue<CasNode>::Node;
        CasQNode* AcquireCasNode();
        void RecycleCasNode(CasQNode* node) noexcept;
        // 入队 + 组提交主循环。record 为空表示走就地编码路径。
        // sync=本次写入是否要求强制 fsync（入队时 OR 进 pending_sync_）。
        Status AppendInternal(const std::string& key, const std::string& value,
            RecordType type, uint64_t* sequence, bool sync);
        bool TryEnterWriter(Status* error);
        void LeaveWriter() noexcept;
        bool BeginCasWrite(Status* error);
        void EndCasWrite();

        struct WriterAdmissionGuard {
            explicit WriterAdmissionGuard(WAL* owner) noexcept : wal(owner) {}
            ~WriterAdmissionGuard() { if (wal) wal->LeaveWriter(); }
            WriterAdmissionGuard(const WriterAdmissionGuard&) = delete;
            WriterAdmissionGuard& operator=(const WriterAdmissionGuard&) = delete;
            WAL* wal;
        };
        struct CasWriterGuard {
            WAL* owner;
            ~CasWriterGuard() { owner->EndCasWrite(); }
        };
        // 在 mu_ 内把刷盘/失败水位发布到原子镜像，并唤醒等待者。
        // 调用时持有 mu_：让失败的 legacy 批次变为粘性错误，并令错误之前
        // 预留的每个票号都失败。后续直接编码者在观察到 last_error_ 后，
        // 会推进各自的 append_ticket_ 轮次。
        void FailLegacyQueueLocked(Status* error);
        Status FailLegacyTicketLocked(uint64_t my_ticket, Status* error);
        void PublishProgress();
        // 编码路径按需 notify：只在有 cv waiter 时才 notify_all，
        // 避免每条记录无条件唤醒所有 follower（8线程下每条 ~7 次无效唤醒）。
        void NotifyCvIfWaiters() {
            if (cv_waiters_.load(std::memory_order_relaxed) > 0)
                cv_.notify_all();
        }

        std::string path_;                    // WAL 文件路径
        std::unique_ptr<WritableFile> file_;  // 追加写句柄（可套缓冲装饰器）
        mutable std::mutex mu_;               // 组提交锁：保护队列/票号/水位
        std::condition_variable cv_;          // cv 等待路径 + RetireGeneration 排空等待
        // 最高位关闭准入；低位统计每个已准入的写调用，
        // 包括尚未获取 mu_ 的调用者。
        static constexpr uint64_t kWriterAdmissionClosed = uint64_t{ 1 } << 63;
        static constexpr uint64_t kWriterAdmissionCountMask = ~kWriterAdmissionClosed;
        std::atomic<uint64_t> writer_admission_state_{ 0 };
        bool        stopped_ = false;           // mu_ 保护：RetireGeneration 后旧 WAL 永久 fail-closed
        size_t      cas_writers_inflight_ = 0; // mu_ 保护：已准入且尚未完成的 CAS 写者
        bool        sync_;                    // true=调用方要求持久化（严格或预算）
        bool        budget_mode_ = false;     // true=后台按时间/字节刷盘，写者不等 fsync
        bool        collect_write_path_stats_;  // 统计开关（关闭时零开销）
        Tuning      tuning_;                  // 写路径调优（默认全关=旧行为）
        // 自适应聚批所需 CPU 并发数只在 WAL 初始化时查询一次，绝不放在 Append 热路径。
        uint32_t    cas_batch_hardware_threads_ = 0;
        MetadataCallbacks metadata_callbacks_;
        std::atomic<uint64_t> bytes_{ 0 };    // 本轮累计写入字节（轮转依据）
        // 以下为分段统计计数器：relaxed 原子累加，仅统计开关打开时更新。
        std::atomic<uint64_t> mutex_wait_ns_{ 0 };
        std::atomic<uint64_t> queue_wait_ns_{ 0 };
        std::atomic<uint64_t> ticket_wait_ns_{ 0 };
        std::atomic<uint64_t> cas_completion_wait_ns_{ 0 };
        std::atomic<uint64_t> append_io_ns_{ 0 };
        std::atomic<uint64_t> flush_to_os_ns_{ 0 };
        std::atomic<uint64_t> sync_ns_{ 0 };
        std::atomic<uint64_t> sync_calls_{ 0 };
        std::atomic<uint64_t> append_io_calls_{ 0 };
        std::atomic<uint64_t> flush_to_os_calls_{ 0 };
        AtomicDurationCounter encoding_duration_;
        AtomicDurationCounter group_commit_wait_duration_;
        AtomicDurationCounter cas_batch_wait_duration_;
        AtomicDurationCounter cas_hole_wait_duration_;
        std::atomic<uint64_t> cas_hole_wait_timeouts_{ 0 };
        std::atomic<uint64_t> cas_hole_wait_wakeups_{ 0 };
        AtomicDurationCounter metadata_commit_duration_;
        AtomicDurationCounter cas_node_acquire_duration_;
        AtomicDurationCounter cas_node_recycle_duration_;
        AtomicDurationCounter cas_enqueue_reserve_duration_;
        AtomicDurationCounter cas_enqueue_link_duration_;
        AtomicDurationCounter cas_queue_drain_duration_;
        AtomicDurationCounter cas_batch_assemble_duration_;
        AtomicDurationCounter io_mutex_wait_duration_;
        AtomicDurationCounter batch_buffer_build_duration_;
        AtomicDurationCounter prepare_write_duration_;
        AtomicDurationCounter durable_boundary_duration_;
        std::atomic<uint64_t> cas_pool_hits_{ 0 };
        std::atomic<uint64_t> cas_pool_misses_{ 0 };
        std::atomic<uint64_t> cas_queue_reserve_retries_{ 0 };
        std::atomic<uint64_t> cas_leader_contention_{ 0 };
        std::atomic<uint64_t> cas_batch_adaptive_skips_{ 0 };
        std::atomic<uint64_t> cas_completion_spin_iterations_{ 0 };
        std::atomic<uint64_t> cas_completion_yields_{ 0 };
        std::atomic<uint64_t> batches_{ 0 };
        std::atomic<uint64_t> records_{ 0 };
        // 批次大小直方图：batch_size_hist_[i] = 恰好 i 条的批次数（i=1..7），
        // [8] = 条数 >= 8 的批次数。仅统计开关打开时更新（relaxed）。
        std::atomic<uint64_t> batch_size_hist_[9]{ 0 };

        // CAS leader 快速路径成员（tuning_.cas_leader 开启时使用）。
        MpscQueue<CasNode> cas_queue_;                  // 无锁队列（多生产者单消费者）
        std::atomic<bool> cas_leader_{ false };         // leader 标志（写者 CAS 竞争）
        // 消费者待刷节点直接沿 MPSC Node::next 串联；不再用 vector 暂存，
        // 避免 DrainCas 在已取得队列所有权后因 push_back 扩容抛异常。
        MpscQueue<CasNode>::Node* cas_hold_head_ = nullptr;
        MpscQueue<CasNode>::Node* cas_hold_tail_ = nullptr;
        // DrainCas 仅由持有 cas_leader_ 的单一消费者访问；构造期预留批次缓冲，
        // 普通批次不扩容，超大单条记录直接写入节点缓冲。
        std::string cas_io_buf_;
        MpscQueue<CasNode>::Node* cas_old_head_ = nullptr;  // 上一次 drain 的 last（head_，待释放）
        // 有界复用已完成的 CAS 节点，避免每条写入都触发节点/编码缓冲分配。
        std::mutex cas_pool_mu_;
        std::vector<MpscQueue<CasNode>::Node*> cas_pool_;
        static constexpr size_t kCasNodePoolLimit = 256;
        std::atomic<uint64_t> cas_flushed_seq_{ 0 };    // 已刷连续前缀水位
        // 空洞等待专用，不复用组提交 mu_/cv_。
        // DrainCas 的空洞等待使用独立锁；RetireGeneration 等待时会释放 mu_，
        // 但仍不能让消费者在组提交锁上等待生产者链接。写者 Push 后 notify。
        std::mutex              cas_hole_mu_;
        std::condition_variable cas_hole_cv_;

        // legacy 编码路径的待刷盘队列（mu_ 保护）；就地编码路径不用它。
        std::vector<PendingWrite> pending_;
        // direct-encode 路径中与 active_buf_ 一一对应的栈上 waiter；与 active_buf_
        // 在同一 mu_ 临界区内 append/swap，避免为每条记录额外构造 PendingWrite。
        std::vector<LegacyTicketWaiter*> active_waiters_;
        // 就地编码路径下，本批已入队的记录条数（仅用于统计）。
        size_t      pending_records_ = 0;
        // 当前待刷盘批是否有写者要求强制 fsync（mu_ 保护）。入队时按 OR 累积，
        // leader 取批时捕获并清零。与全局 sync_ 取 OR 决定 FlushBatch 是否 Sync。
        // 标志在入队段/取批段维护，与 spin/cv 等待路径无关，两路全覆盖。
        bool        pending_sync_ = false;
        // 复用的批容器与 I/O 缓冲：swap 而非 move，保住容量避免每批重新分配。
        std::vector<PendingWrite> batch_scratch_;
        std::string active_buf_;   // 就地编码路径：当前批的记录字节累积处
        uint64_t active_buffer_last_sequence_ = 0; // mu_ 保护：active_buf_ 最后一条已编码记录序号
        std::string io_buf_;       // legacy 路径：leader 拼接整批的复用缓冲
        bool        leader_active_ = false;  // 是否有 leader 正在 mu_ 外刷盘
        bool        gathering_ = false;      // leader 已放开锁，正在等跟随者入队
        std::atomic<int> cv_waiters_{ 0 };   // 正睡在 cv_ 上的写者数（编码路径按需 notify）
        uint64_t    next_ticket_ = 0;        // 下一个可领取的票号（单调递增）
        // 下一条允许把编码字节接进 active_buf_/pending_ 的票号。
        // 大记录的编码在锁外进行，故它会暂时落后于 next_ticket_。
        // 接字节必须按票号顺序，WAL 里的序列号才不会交错。
        // 用原子是为了等票号时不必先睡进 futex。
        std::atomic<uint64_t> append_ticket_{ 0 };
        uint64_t    flushed_ticket_ = 0;     // 已成功刷盘水位：票号<它即成功
        uint64_t    failed_ticket_ = 0;      // 已失败水位：票号<它即失败
        Status      last_error_;             // 最近一次刷盘错误（失败者返回它）
        Status      open_status_;            // 打开文件错误
        std::atomic<uint64_t> next_sequence_{ 1 };  // 下一条记录的全局序列号（legacy cv 路径分配；CAS 路径由 cas_queue_ 带序号 tail 分配，此字段仅 cv 路径与轮转基线使用）

        // 保留的计数（当前未使用）：PublishProgress 无条件 cv_.notify_all()，
        // RetireGeneration 用谓词等待，不依赖此计数。
        std::atomic<int>      reset_waiters_{ 0 };

        // 预算刷盘：与组提交锁分开，避免 fsync 期间堵住入队。
        // 编号 WAL（WAL-<代际>.log）在预算模式下换段：写者继续往新文件追加，
        // FlushFileBuffers 只作用在已经封口的旧文件上，两者不再抢同一把文件锁。
        // wal.log / 其它名字保持原文件内刷盘（旧行为）。严格模式不换段。
        // 串行化段准备流程；流程持有此锁期间可先获取 io_mu_，再获取 mu_
        // （元数据提交失败时也会直接获取 mu_）。
        // RetireGeneration 本身不获取此锁，也不在此处执行目录清理。
        std::mutex              segment_prepare_mu_;
        std::mutex              io_mu_;
        // 覆盖所有能产生 durable boundary 的真实 Sync：锁定顺序、Sync、ordinal
        // 分配和 descriptor 发布构成一个线性化区间。持有此锁时绝不获取 io_mu_。
        std::mutex              durable_sync_order_mu_;
        uint64_t                next_durable_sync_ordinal_ = 0;
        std::mutex              sync_mu_;
        std::condition_variable sync_cv_;
        std::atomic<bool>       stop_sync_{ false };
        std::atomic<bool>       fail_sync_loop_for_testing_{ false };
        std::atomic<bool>       sync_thread_failed_{ false };
        std::jthread           sync_thread_;
        std::atomic<bool>       final_sync_done_{ false };
        std::atomic<uint64_t>   unsynced_bytes_{ 0 };
        uint64_t active_segment_last_sequence_ = 0; // io_mu_ 保护：当前 file_ 最后一条已追加记录序号
        std::string             segment_stem_;
        uint32_t                segment_index_ = 0;
        uint32_t                opened_index_ = 0;
        bool                    segment_switch_ = false;
        std::unique_ptr<WritableFile> next_;
        std::string             next_path_;
        uint32_t                next_index_ = 0;
        // 提前建好、目录项已经同步过的后续段。封口只换句柄，不再每次建文件、同步目录。
        // 段里一旦写过数据就不能覆盖：这些记录要留到 memtable 刷进 SST 之后才删。
        struct ReadySegment {
            std::unique_ptr<WritableFile> file;
            std::string path;
            uint32_t index = 0;
        };
        std::vector<ReadySegment> segment_pool_;
        std::atomic<uint64_t>   segment_dirs_{ 0 };

        void DiscardReadySegments();
    };

} // namespace lsm
