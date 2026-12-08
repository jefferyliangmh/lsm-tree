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
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "lsm/crc32c.h"
#include "lsm/internal_key.h"
#include "lsm/options.h"
#include "lsm/status.h"
#include "lsm/env.h"
#include "lsm/write_batch.h"

namespace lsm {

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
    // 两条等待路径（由 Tuning::spin_ns 选择，磁盘格式完全一致）：
    //   spin_ns == 0：传统 condition_variable。等待者必须持有 mu_ 才能睡，
    //                被唤醒后还要重新抢 mu_ 才能复查票号，与 Leader 和新到
    //                写者形成护航队列（convoy）。
    //   spin_ns  > 0：先自旋 spin_ns 纳秒，再落到 C++20 atomic::wait
    //                （Windows = WaitOnAddress，Linux = futex）。等待者全程
    //                不持有 mu_，Leader 发布进度也不需要等待者让出锁。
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
            uint64_t queue_wait_ns = 0;   // 等待自己票号被发布的累计纳秒
            uint64_t append_io_ns = 0;    // 文件 Append 系统调用累计纳秒
            uint64_t sync_ns = 0;         // fsync/FlushFileBuffers 累计纳秒
            uint64_t batches = 0;         // leader 实际刷盘批次数
            uint64_t records = 0;         // 累计入队记录条数
            uint64_t segment_dirs = 0;    // 预算换段时的目录同步次数（不是每段一次）
            // 编码分段耗时（ns）：resize / 拷贝+头 / CRC（统计开关打开时更新）。
            uint64_t encode_resize_ns = 0;
            uint64_t encode_copy_ns = 0;
            uint64_t encode_crc_ns = 0;
            uint64_t wait_turn_ns = 0;
            // 批次大小直方图：hist[i] = 恰好 i 条的批次数（i=1..7），
            // hist[8] = 条数 >= 8 的批次数。用于跟踪组提交聚合度，确认
            // 「每批 1 条、批次数 ≈ 记录数」的未聚合现象。
            uint64_t batch_size_hist[9] = { 0 };
        };

        // 写路径调优开关。默认全 0/false，行为与改造前逐字节一致。
        struct Tuning {
            // > 0 时启用「自旋 + atomic::wait」等待路径，单位纳秒。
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
            // true 时 WAL 走「写者入队 + 后台单消费者 64KB 批量刷盘」流水线
            //（A/B 开关 LSM_WAL_PIPELINE，默认关）。正确性优先，性能后验。
            bool     pipeline = false;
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
            bool collect_write_path_stats, const Tuning& tuning, bool read_only);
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
        //   *stopped_early 并打审计日志（tolerate 尾部残留视为可忽略，继续返回 OK；
        //   point_in_time 停在一致点），不执行 TruncateFile/重开追加句柄。
        Status Recover(uint64_t last_sequence, std::vector<Record>* records,
            WalRecoveryMode mode = WalRecoveryMode::kTolerateCorruptedTail,
            bool* stopped_early = nullptr, bool read_only = false);
        // 便捷重载：忽略错误、从 0 续号，仅供测试/工具使用。
        std::vector<Record> Recover();
        // 抬高下一序列号（只增不减），恢复后由 DB 对齐 SST 与 WAL 的号段。
        void SetNextSequence(uint64_t sequence);
        // 打开文件时的错误（构造不抛异常，调用方须检查）。
        const Status& OpenStatus() const noexcept { return open_status_; }
        // 轮转：等组提交排空后 Flush 残留缓冲，再截断重建 WAL 文件。
        Status Reset();

        // 本轮 WAL 累计写入字节数（Reset 清零），DB 据此触发轮转。
        uint64_t BytesWritten() const noexcept {
            return bytes_.load(std::memory_order_relaxed);
        }
        // 读取写路径分段统计快照（relaxed 读，允许轻微滞后）。
        WriteStats GetWriteStats() const noexcept;

    private:
        // 落盘流水线节点：写者编码后无锁入队，后台单消费者按 seq 排序、
        // 攒 64KB 批量刷盘，写者等 done 后读 seq 写 memtable。
        struct BatchNode {
            uint64_t seq = 0;
            std::string record;   // 写者编码后的记录（含 CRC + 长度前缀）
            bool sync = false;
            std::atomic<bool> done{ false };
            bool ok = false;      // 刷盘是否成功
        };

        // 待刷盘队列元素：一条（或一整批拼接的）编码字节 + 领取的票号。
        struct PendingWrite {
            std::string record;   // 仅 legacy 编码路径使用
            uint64_t    ticket;   // 票号：刷盘进度以「票号 < 水位」判定完成
        };

        // leader 专用：把整批字节一次 Append + 可选 Sync。在 mu_ 外执行。
        // direct_buf 非空=就地编码路径（字节已拼好）；否则拼接 batch 各记录。
        // batch_sync=本批有写者显式要求 fsync：无条件返回前 Sync；
        // 全局 sync_ 仅在未开预算时才逐批 Sync（预算模式交后台封口刷盘）。
        Status FlushBatch(const std::vector<PendingWrite>& batch,
            const std::string* direct_buf, bool batch_sync);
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
        void EncodeRecord(std::string* buf, uint64_t sequence, RecordType type,
            const std::string& key, const std::string& value);
        // 等到 append_ticket_ == my_ticket。调用前必须持有 lk，返回时仍持有。
        // 已经轮到自己则立即返回；否则先放开锁 pause 自旋，再睡到条件变量上。
        void WaitAppendTurn(std::unique_lock<std::mutex>& lk, uint64_t my_ticket);
        // 自旋 + atomic::wait 等待自己的票号被发布。true=已刷盘，false=已失败。
        bool WaitForTicket(uint64_t my_ticket);
        // 落盘流水线：写者编码后入队，后台单消费者批量刷盘（PoC 方式）。
        Status AppendPipeline(const std::string& key, const std::string& value,
            RecordType type, uint64_t* sequence, bool sync);
        void PipelineLoop();   // 后台刷盘线程主体
        // 入队 + 组提交主循环。record 为空表示走就地编码路径。
        // sync=本次写入是否要求强制 fsync（入队时 OR 进 pending_sync_）。
        Status AppendInternal(const std::string& key, const std::string& value,
            RecordType type, uint64_t* sequence, bool sync);
        // 在 mu_ 内把刷盘/失败水位发布到原子镜像，并唤醒等待者。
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
        std::condition_variable cv_;          // cv 等待路径 + Reset 排空等待
        bool        sync_;                    // true=调用方要求持久化（严格或预算）
        bool        budget_mode_ = false;     // true=后台按时间/字节刷盘，写者不等 fsync
        bool        collect_write_path_stats_;  // 统计开关（关闭时零开销）
        Tuning      tuning_;                  // 写路径调优（默认全关=旧行为）
        std::atomic<uint64_t> bytes_{ 0 };    // 本轮累计写入字节（轮转依据）
        // 以下为分段统计计数器：relaxed 原子累加，仅统计开关打开时更新。
        std::atomic<uint64_t> mutex_wait_ns_{ 0 };
        std::atomic<uint64_t> queue_wait_ns_{ 0 };
        std::atomic<uint64_t> append_io_ns_{ 0 };
        std::atomic<uint64_t> sync_ns_{ 0 };
        std::atomic<uint64_t> batches_{ 0 };
        std::atomic<uint64_t> records_{ 0 };
        // 批次大小直方图：batch_size_hist_[i] = 恰好 i 条的批次数（i=1..7），
        // [8] = 条数 >= 8 的批次数。仅统计开关打开时更新（relaxed）。
        std::atomic<uint64_t> batch_size_hist_[9]{ 0 };
        // 编码分段耗时（ns，仅统计开关打开时更新）：resize / 拷贝+头 / CRC。
        std::atomic<uint64_t> encode_resize_ns_{ 0 };
        std::atomic<uint64_t> encode_copy_ns_{ 0 };
        std::atomic<uint64_t> encode_crc_ns_{ 0 };
        // WaitAppendTurn 等票号耗时（ns）。
        std::atomic<uint64_t> wait_turn_ns_{ 0 };

        // 落盘流水线（PoC 方式）：写者编码后入队，后台单消费者按 seq 排序、
        // 攒 64KB 批量刷盘。写者等 done（sync）或立即返回（预算）。
        std::mutex batch_mu_;                       // 入队锁（短临界区）
        std::vector<BatchNode*> batch_pending_;     // 写者刚入队、后台未取走的节点
        std::vector<BatchNode*> batch_hold_;        // 后台持有、未刷的节点（按 seq 排序）
        std::condition_variable batch_cv_;          // 写者入队后 notify 后台
        std::jthread batch_thread_;                 // 后台刷盘线程
        std::atomic<uint64_t> batch_flushed_seq_{ 0 };  // 已刷连续前缀水位
        std::atomic<uint64_t> batch_failed_seq_{ 0 };   // 失败水位
        std::atomic<bool> batch_stop_{ false };     // 停止刷盘线程
        std::atomic<int> batch_waiters_{ 0 };       // 等 done 的写者数

        // legacy 编码路径的待刷盘队列（mu_ 保护）；就地编码路径不用它。
        std::vector<PendingWrite> pending_;
        // 就地编码路径下，本批已入队的记录条数（仅用于统计）。
        size_t      pending_records_ = 0;
        // 当前待刷盘批是否有写者要求强制 fsync（mu_ 保护）。入队时按 OR 累积，
        // leader 取批时捕获并清零。与全局 sync_ 取 OR 决定 FlushBatch 是否 Sync。
        // 标志在入队段/取批段维护，与 spin/cv 等待路径无关，两路全覆盖。
        bool        pending_sync_ = false;
        // 复用的批容器与 I/O 缓冲：swap 而非 move，保住容量避免每批重新分配。
        std::vector<PendingWrite> batch_scratch_;
        std::string active_buf_;   // 就地编码路径：当前批的记录字节累积处
        std::string io_buf_;       // legacy 路径：leader 拼接整批的复用缓冲
        bool        leader_active_ = false;  // 是否有 leader 正在 mu_ 外刷盘
        bool        gathering_ = false;      // leader 已放开锁，正在等跟随者入队
        std::atomic<int> writers_in_{ 0 };   // 正停在 Append/AppendBatch 里的写者数
        std::atomic<int> cv_waiters_{ 0 };   // 正睡在 cv_ 上的写者数（编码路径按需 notify）
        uint64_t    next_ticket_ = 0;        // 下一个可领取的票号（单调递增）
        // 下一条允许把编码字节接进 active_buf_/pending_ 的票号。
        // 大记录的编码在锁外进行，故它会暂时落后于 next_ticket_。
        // 接字节必须按票号顺序，WAL 里的序列号才不会交错。
        // Reset 必须等到它追上 next_ticket_，否则锁外还在编码的写者
        // 会把字节写进已经换掉的文件。用原子是为了等票号时不必先睡进 futex。
        std::atomic<uint64_t> append_ticket_{ 0 };
        uint64_t    flushed_ticket_ = 0;     // 已成功刷盘水位：票号<它即成功
        uint64_t    failed_ticket_ = 0;      // 已失败水位：票号<它即失败
        Status      last_error_;             // 最近一次刷盘错误（失败者返回它）
        Status      open_status_;            // 打开文件错误
        std::atomic<uint64_t> next_sequence_{ 1 };  // 下一条记录的全局序列号（MPSC 无锁分配）

        // 无锁等待路径的发布镜像。只在 mu_ 内写，等待者在 mu_ 外读。
        // publish_epoch_ 每完成一批（无论成败）自增，保证失败也能唤醒等待者。
        std::atomic<uint64_t> published_ticket_{ 0 };
        std::atomic<uint64_t> failed_ticket_atomic_{ 0 };
        std::atomic<uint64_t> publish_epoch_{ 0 };
        // 只有 Reset() 在等 cv_ 时才需要 notify_all，避免无谓的广播开销。
        std::atomic<int>      reset_waiters_{ 0 };

        // 预算刷盘：与组提交锁分开，避免 fsync 期间堵住入队。
        // 编号 WAL（WAL-<代际>.log）在预算模式下换段：写者继续往新文件追加，
        // FlushFileBuffers 只作用在已经封口的旧文件上，两者不再抢同一把文件锁。
        // wal.log / 其它名字保持原文件内刷盘（旧行为）。严格模式不换段。
        std::mutex              io_mu_;
        std::mutex              sync_mu_;
        std::condition_variable sync_cv_;
        std::atomic<bool>       stop_sync_{ false };
        std::jthread           sync_thread_;
        std::atomic<uint64_t>   unsynced_bytes_{ 0 };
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