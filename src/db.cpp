// ============================================================================
// 文件: src/db.cpp
// 模块: LSM-Tree KV 引擎核心（DB 门面）
// 职责: 串联写路径（WAL→memtable→轮转）、读路径（SuperVersion + 连续完成水位）、
//       flush/compaction 后台流水线与崩溃恢复（MANIFEST 回放 + WAL 重放）。
//
// 设计要点:
//   - 写路径总调度: Put/Delete/Write 统一进 WriteInternal（P1-7 合并单条路径，
//     P1-8 支持 WriteBatch 批量）；顺序固定为 背压等待 → WAL 追加 → memtable
//     插入 → 轮转判断。WAL 先行（先日志后数据）保证崩溃可恢复。
//   - 背压: immutable 达到 stop(默认4) 停等 flush；达到 slowdown(默认2)
//     且 L0 文件数 >= max(level0_trigger*2, 4) 才短睡（健康 L0 不因队列到 2
//     就每个 Put 睡 1ms）；compaction 积压达 max_compaction_backlog 再短睡；
//     P1-5 lock_free_backpressure 用原子镜像做无锁快路径，避免拿全局锁。
//   - 轮转（P1-6）: WAL 创建 + SyncDir 移出 impl_->write_mu_ 独占区，impl_->rotate_mu_
//     串行化轮转 I/O；memtable/WAL 指针替换段仍持 impl_->write_mu_ 独占（正确性关键）。
//   - flush（P1-4）: BuildImmutableSst 可并行构建，FlushImmutablesParallel
//     按队列顺序串行提交 VersionEdit（MANIFEST 顺序性）；flush_threads 默认 1。
//   - 读路径: SuperVersion（mem/imm/version 引用组合）+ impl_->completed_seq_ acquire 快照，
//     全程不拿写锁，是读吞吐核心；CompareUserKeys 直接比 Slice（5.3）。
//   - compaction: 策略选文件 → DoCompaction 归并（4.5 一次遍历建索引）→
//     LogAndApply 安装新版本 → 清理旧 SST；在途/排队计入背压 backlog。
//   - 恢复: 先回放 MANIFEST 重建 VersionSet，再按代际从旧到新重放 WAL；
//     sequence <= manifest_sequence 的记录已固化进 SST，跳过即幂等。
// 性能相关: 写吞吐取决于 WAL 组提交与背压阈值；读吞吐取决于无锁读视图与
//           block cache；flush/compaction 分池并行，不阻塞前台读写。
// 注意事项: 写者持 impl_->write_mu_ 共享端，仅轮转指针替换取独占；impl_->memtable_mu_ 保护
//           队列与指针；impl_->rotate_mu_/impl_->flush_mu_/impl_->compaction_mu_ 各自串行化对应段；
//           impl_->file_number_mu_ 只保护取号；VersionEdit 必须经 LogAndApply 串行落盘。
// ============================================================================
#include "lsm/db.h"
#include "lsm/env.h"
#include "lsm/wal_manifest_worker.h"
#include "meta_query.h"
#include "read_primitive.h"
#include "write_primitive.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <limits>
#include <map>
#include <mutex>
#include <new>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace lsm {

    namespace {
        // 功能: 解析 "WAL-<代际>.log" 或预算换段产生的 "WAL-<代际>_<段号>.log"。
        // 段号 0 只写成 WAL-<代际>.log，不接受 WAL-<代际>_0.log。
        struct WalFileName {
            uint64_t generation = 0;
            uint32_t segment = 0;
        };

        bool ParseWalName(const std::string& name, WalFileName* out) {
            constexpr const char* prefix = "WAL-";
            constexpr const char* suffix = ".log";
            constexpr size_t prefix_size = 4;
            constexpr size_t suffix_size = 4;
            if (name.size() <= prefix_size + suffix_size ||
                name.compare(0, prefix_size, prefix) != 0 ||
                name.compare(name.size() - suffix_size, suffix_size, suffix) != 0)
                return false;
            const char* begin = name.data() + prefix_size;
            const char* end = name.data() + name.size() - suffix_size;
            uint64_t generation = 0;
            const auto parsed = std::from_chars(begin, end, generation);
            if (parsed.ec != std::errc{} || parsed.ptr == begin ||
                std::to_string(generation) != std::string(begin, parsed.ptr))
                return false;  // 拒绝 WAL-01.log 这类别名。
            uint32_t segment = 0;
            if (parsed.ptr != end) {
                if (*parsed.ptr != '_') return false;
                const char* segment_begin = parsed.ptr + 1;
                const auto segment_parsed = std::from_chars(segment_begin, end, segment);
                if (segment_parsed.ec != std::errc{} || segment_parsed.ptr != end ||
                    segment == 0 ||
                    std::to_string(segment) != std::string(segment_begin, end))
                    return false;  // 拒绝 WAL-1_01.log 这类别名。
            }
            out->generation = generation;
            out->segment = segment;
            return true;
        }

        // 三处打开 WAL 必须用同一份调优，否则轮转后预算刷盘或预分配会丢掉。
        WAL::Tuning MakeWalTuning(const Options& opt) {
            WAL::Tuning tuning;
            tuning.spin_ns = opt.wal_spin_ns;
            tuning.direct_encode = opt.wal_direct_encode;
            const bool budget = opt.sync_wal &&
                (opt.wal_sync_interval_us > 0 || opt.wal_bytes_per_sync > 0);
            // 严格每批 fsync 不叠用户态缓冲（多一次拷贝，对毫秒级落盘没有帮助）。
            // 预算模式才把间隔/字节阈值传下去。sync_wal=false 时清零，避免后台
            // FlushFileBuffers 拖住本来不落盘的写路径。
            tuning.write_buffer_bytes = (opt.sync_wal && !budget) ? 0 : opt.write_buffer_bytes;
            tuning.sync_interval_us = budget ? opt.wal_sync_interval_us : 0;
            tuning.bytes_per_sync = budget ? opt.wal_bytes_per_sync : 0;
            tuning.group_commit_us = opt.wal_group_commit_us;
            tuning.preallocate_bytes = opt.wal_preallocate_bytes;
            tuning.stats_sample_every = opt.write_path_stats_sample_every;
            tuning.cas_leader = opt.wal_cas;
            tuning.cas_batch_us = opt.wal_cas_batch_us;
            tuning.cas_batch_adaptive = opt.wal_cas_batch_adaptive;
            tuning.cas_completion_spin_iterations = opt.wal_cas_completion_spin_iterations;
            return tuning;
        }

        bool ParseWalGeneration(const std::string& name, uint64_t* generation) {
            WalFileName parsed;
            if (!ParseWalName(name, &parsed)) return false;
            *generation = parsed.generation;
            return true;
        }

        // 功能: 计算从 started 到当前的耗时，单位纳秒。
        // 原理: steady_clock 单调递增、不受系统改时影响，适合延迟测量；
        //       仅在 collect_write_path_stats 开启时被调用，关闭时零开销。
        uint64_t ElapsedNanos(std::chrono::steady_clock::time_point started) {
            return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - started).count());
        }

        // C2 计时：steady_clock 纪元毫秒（封存表入队时刻戳用）。
        int64_t SteadyNowMs() {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count();
        }

        // C2 计时守卫：impl_->flush_mu_ 获取等待。collect=false 时不取时、零开销，
        // 锁行为与裸 lock_guard 完全一致。等待段在加锁成功后立即结算
        // （只计等待，不含临界区）；析构只放锁。
        struct TimedFlushLock {
            std::unique_lock<std::mutex> lk;
            std::atomic<uint64_t>& hold_counter;
            std::chrono::steady_clock::time_point hold_started{};
            std::chrono::steady_clock::time_point wait_started{};
            AtomicLatencyHistogram& wait_histogram;
            AtomicLatencyHistogram& hold_histogram;
            bool collect = false;
            bool wait_sampled = false;
            bool hold_sampled = false;

            TimedFlushLock(std::mutex& m, std::atomic<uint64_t>& wait,
                std::atomic<uint64_t>& hold, AtomicLatencyHistogram& wait_hist,
                AtomicLatencyHistogram& hold_hist, bool collect_stats)
                : lk(m, std::defer_lock), hold_counter(hold),
                  wait_histogram(wait_hist), hold_histogram(hold_hist), collect(collect_stats) {
                if (collect) {
                    wait_started = std::chrono::steady_clock::now();
                    wait_sampled = wait_histogram.MarkEligible();
                }
                lk.lock();
                if (collect) {
                    const auto now = std::chrono::steady_clock::now();
                    const auto elapsed = ElapsedNanos(wait_started);
                    wait.fetch_add(elapsed, std::memory_order_relaxed);
                    if (wait_sampled) wait_histogram.Record(elapsed);
                    hold_sampled = hold_histogram.MarkEligible();
                    hold_started = now;
                }
            }

            ~TimedFlushLock() {
                if (!collect) return;
                const uint64_t elapsed = ElapsedNanos(hold_started);
                hold_counter.fetch_add(elapsed, std::memory_order_relaxed);
                if (hold_sampled) hold_histogram.Record(elapsed);
            }
        };

        // C2 计时守卫 TimedCompactionLock 已迁移至 db.h 私有区
        //（CompactLocked 签名需要；单一所有权放/回锁修复见其注释）。

        // 同进程内已打开的目录登记表。文件锁只能挡住"另一个进程"，
        // POSIX fcntl 对同进程的第二个 fd 直接放行，会让两个 DB 实例
        // 同时重放 WAL、同时追加 MANIFEST。这里补齐这一层。
        std::mutex g_open_dirs_mu;
        std::map<std::string, int> g_open_dirs;
        // 一次性故障钩子：序列完成预约已被消费、但连续水位尚未发布之间的
        // 短暂窗口。
        std::atomic<bool> g_fail_next_completion_after_slot_release{ false };
        // 读路径异常处理测试用的一次性确定性故障。
        std::atomic<bool> g_fail_next_point_read_for_testing{ false };
        // WR-D1 测试钩子：在下一个 CompleteSequenceRange 入口暂停（此时 WAL
        // 已持久化、MemTable 已应用、WAL 内部锁已释放），直到测试释放。
        // 这能让连续水位确定性地落后于另一线程上完成的较晚批次。
        // 被暂停的写者仍持有 write_mu_ 共享锁，故暂停期间测试不得
        // 请求独占写操作（Flush/轮转）。
        std::atomic<bool> g_pause_next_completion{ false };
        std::atomic<bool> g_completion_pause_entered{ false };
        std::atomic<bool> g_completion_pause_release{ false };
        std::mutex g_completion_pause_mu;
        std::condition_variable g_completion_pause_cv;
        // Group Commit 集成测试钩子：暂停下一次真正进入 DB MANIFEST boundary
        // commit helper 的 worker callback，使随后已发布的 descriptor 确定性排队。
        std::atomic<bool> g_pause_next_wal_manifest_batch{ false };
        std::atomic<bool> g_wal_manifest_batch_pause_entered{ false };
        std::atomic<bool> g_wal_manifest_batch_pause_release{ false };
        std::mutex g_wal_manifest_batch_pause_mu;
        std::condition_variable g_wal_manifest_batch_pause_cv;

        // 功能: 把 db_path 规范化为同进程登记表的键。
        // 原理: weakly_canonical 允许路径尚不存在；失败时退回 lexically_normal
        //       保证总能得到键。Windows 下统一分隔符为 '/' 并转小写，
        //       使 "C:\Foo" 与 "c:/foo" 视为同一目录（NTFS 大小写不敏感）。
        // 线程安全: 纯函数；登记表互斥由调用方持 g_open_dirs_mu 保证。
        std::string CanonicalDbPath(const std::string& path) {
            std::error_code ec;
            auto canonical = std::filesystem::weakly_canonical(
                std::filesystem::path(path), ec);
            std::string key = ec ? std::filesystem::path(path).lexically_normal().string()
                : canonical.string();
#ifdef _WIN32
            for (auto& c : key) {
                if (c == '\\') c = '/';
                if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
            }
#endif
            return key;
        }

        // 功能: 构造期目录锁的栈上 RAII 守卫。
        // 原理: DB 构造函数中途抛异常时 ~DB() 不会执行（C++ 语义：仅已构造
        //       成员逆序析构），裸指针 impl_->lock_handle_ 无人释放，LOCK 文件锁与
        //       句柄泄漏，导致同目录无法再次打开（Windows 按句柄记账，泄漏的
        //       句柄仍持锁，重开 LockFileEx 直接失败）。本守卫在构造成功时
        //       dismiss() 交还所有权给成员（由 ~DB 释放）；任何中途抛异常路径
        //       栈展开自动 UnlockFile，杜绝泄漏。
        // 线程安全: 仅构造线程使用，无并发。
        struct CtorLockGuard {
            void** handle;
            bool* registered;
            const std::string* key;
            bool dismissed = false;
            ~CtorLockGuard() noexcept {
                if (dismissed) return;
                // 先释放 OS 锁，再移除进程内预占。
                // 否则同一进程的另一个打开者可能穿过注册表，
                // 而前一个构造函数仍持有跨进程锁。
                if (handle && *handle) {
                    void* owned = *handle;
                    *handle = nullptr;
                    try { FileSystem::Default()->UnlockFile(owned); }
                    catch (...) {
                        std::fprintf(stderr, "[DB ctor] UnlockFile raised during rollback\n");
                    }
                }
                if (registered && *registered && key) {
                    try {
                        std::lock_guard lk(g_open_dirs_mu);
                        auto it = g_open_dirs.find(*key);
                        if (it != g_open_dirs.end()) g_open_dirs.erase(it);
                        *registered = false;
                    }
                    catch (...) {
                        std::fprintf(stderr, "[DB ctor] open-directory rollback failed\n");
                    }
                }
            }
        };
    }

    // ============================================================================
    // Pimpl 实现：容纳 DB 的全部成员变量（原本在 db.h 的 private 段）。
    // 定义在 db.cpp，公共头不暴露 mutex/atomic/内部状态。
    // ============================================================================
    struct DB::Impl {
        const bool read_only_ = false;
        Options opt_;
        std::atomic<uint64_t> seq_{ 0 };
        std::atomic<uint64_t> completed_seq_{ 0 };
        std::mutex watermark_mu_;
        uint64_t next_expected_ = 1;
        std::vector<std::pair<uint64_t, uint64_t>> completed_ranges_;
        // 已预约 WAL 的写入数量：它们可能仍需要一个乱序完成区间。
        // 容量在 WAL 分配序列号之前预约，因此 CompleteSequenceRange
        // 在数据发布之后不再分配内存。
        size_t completion_slots_inflight_ = 0;
        // WR-D1（读己之写，默认开启）：每线程在该线程上最后一次被本 DB 确认的
        // 写入序号上界。隐式读与新快照会等到连续完成水位追上调用线程自己
        // 已确认的序号，因此即使并发批次乱序完成、水位滞后，成功的 Put/Write
        // 对同线程也立即可见。跨线程可见性仍保持连续水位语义。
        // 条目在 WAL 分配序列号之前创建（可重试失败区）；完成后的更新是无分配的
        // find+assign。线程 id 复用无害：水位单调，已退出线程留下的旧上界
        // 要么已满足，要么 DB 已冻结（等待谓词 fail-closed 退出）。
        // epoch 防止 DB 析构后地址复用时 thread_local 命中悬挂槽。
        static uint64_t NextRywEpoch() {
            static std::atomic<uint64_t> next{ 1 };
            return next.fetch_add(1, std::memory_order_relaxed);
        }
        uint64_t ryw_epoch_ = NextRywEpoch();
        std::mutex ryw_mu_;
        std::unordered_map<std::thread::id, std::unique_ptr<std::atomic<uint64_t>>> ryw_seq_;
        // 每当水位推进，CompleteSequenceRange 都 notify。
        // 等待者持有 watermark_mu_ 并使用此 cv；谓词在粘滞冻结标志与
        // shutdown 时也会退出，故读不会永久挂起。
        std::condition_variable ryw_cv_;
        // 一次 WAL 写入失败可能使活动代际处于不确定状态（MemTable 部分应用
        // 或 Append 异常外泄）。保留活动 WAL 作为恢复源，并禁止轮转/flush
        // 直到重开。
        std::atomic<bool> memtable_apply_failed_{ false };
        // 已持久化的元数据变更可能在读视图发布失败后仍然存在。
        // 保留此前的 SuperVersion，并拒绝所有变更直到重开。
        std::atomic<bool> superversion_publish_failed_{ false };
        // WR-D6：粘滞的后台维护失败。后台 flush/compaction 工作者在 SST I/O
        // 失败（或抛异常）时置位，数据已持久化后前台 flush 失败时也置位。
        // WAL 仍保有每条已确认写入，因此重开即可恢复；在此之前实例拒绝新写入，
        // 而不是在无法落盘的维护之后继续增长内存/WAL。只有成功的完整 flush
        // 排空（瞬时故障后的前台恢复）或重开数据库才清除。
        std::atomic<bool> bg_error_{ false };
        std::shared_ptr<SnapshotRegistry> snapshots_ = std::make_shared<SnapshotRegistry>();
        mutable std::mutex memtable_mu_;
        std::shared_ptr<MemTable> mutable_mem_;
        std::vector<ImmutableMemTable> immutable_mems_;
        std::atomic<size_t> immutable_count_{ 0 };
        // immutable_mems_ 总字节的原子镜像（供 write_buffer_size 字节预算无锁读）。
        // 只在 memtable_mu_ 内随队列增删同步更新，写 release/读 acquire。
        std::atomic<uint64_t> immutable_bytes_{ 0 };
        std::shared_ptr<MergeOperator> merge_op_;
        std::atomic<size_t> l0_file_count_{ 0 };
        uint64_t mutable_log_number_ = 0;
        uint64_t current_wal_number_ = 0;
        // 快照注册在整个 compaction 事务期间排除 compaction，包括为并行 Run
        // 工作者临时释放 compaction_mu_ 的时段。这防止新快照在活跃快照列表
        // 捕获之后、CompactionFilter 丢弃数据之前出现。
        mutable std::shared_mutex snapshot_compaction_mu_;
        mutable std::shared_mutex write_mu_;
        // 检查点闸门：写者取得 write_mu_ 后走原子快路径；
        // 检查点激活先排空持有该共享锁的一批写者。
        std::atomic<bool> checkpoint_active_{ false };
        std::mutex checkpoint_serial_mu_;
        std::mutex checkpoint_gate_mu_;
        std::condition_variable checkpoint_gate_cv_;
        std::mutex rotate_mu_;
        std::mutex flush_mu_;
        std::mutex file_number_mu_;
        // 将 WAL 的 MANIFEST 元数据回调与 flush 的 replay-floor 编辑串行化。
        // 与 memtable_mu_ 组合时锁序为 memtable_mu_ -> wal_metadata_mu_。
        std::mutex wal_metadata_mu_;
        std::condition_variable memtable_cv_;
        std::shared_ptr<ShardedLRUCache> block_cache_;
        VersionSet versions_;
        // 声明在 VersionSet 之后、WAL 之前：逆序析构时 WAL 先 FinalSync 并发布，
        // worker 再 drain/join，最后才析构 VersionSet 与 wal_metadata_mu_。
        WalManifestWorker manifest_worker_;
        // WAL 必须比 ManifestWorker 先析构，以保证 FinalSync descriptor 仍有消费者。
        std::unique_ptr<WAL> wal_;
        VersionManager version_mgr_;
        std::unique_ptr<CompactionPolicy> policy_;
        std::unique_ptr<CompactionIO> compaction_io_;
        RateLimiter rate_limiter_{ 0 };
        std::unique_ptr<FilterPolicy> filter_policy_;
        std::shared_ptr<FilterTelemetry> filter_telemetry_;
        std::unique_ptr<BackgroundScheduler> scheduler_;
        std::atomic<bool> shutdown_{ false };
        std::mutex background_mu_;
        std::condition_variable background_cv_;
        std::jthread bg_;
        std::mutex compaction_mu_;
        std::atomic<bool> compaction_pending_{ false };
        std::atomic<bool> flush_pending_{ false };
        std::atomic<bool> flush_inflight_{ false };
        std::atomic<bool> compaction_inflight_{ false };
        std::atomic<bool> intra_l0_unproductive_{ false };
        std::atomic<int64_t> flush_retry_not_before_ms_{ 0 };
        std::atomic<int64_t> compaction_retry_not_before_ms_{ 0 };
        mutable std::unique_ptr<FileLogger> file_logger_;
        uint64_t ratio_window_puts_ = 0;
        uint64_t ratio_window_gets_ = 0;
        std::atomic<int> flush_running_{ 0 };
        std::atomic<int> compaction_running_{ 0 };
        mutable DB::AtomicStats stats_;
        // 这些计数分开表示 worker boundary batch 与真实 MANIFEST LogAndApply；
        // 一批 descriptor 若已被现存 boundary 覆盖，可能成功完成但不产生新 Edit。
        std::atomic<uint64_t> wal_manifest_edit_attempts_{ 0 };
        std::atomic<uint64_t> wal_manifest_edit_successes_{ 0 };
        std::atomic<uint64_t> wal_manifest_edit_failures_{ 0 };
        std::atomic<uint64_t> wal_manifest_noop_batches_{ 0 };
        void* lock_handle_ = nullptr;
        bool lock_registered_ = false;
        std::string lock_key_;

        // 构造函数：保持成员声明顺序（block_cache_ 必须先于 versions_）。
        Status CommitWalSegmentRange(uint64_t generation,
            uint32_t first_segment, uint32_t last_segment) {
            if (first_segment == 0 || last_segment < first_segment)
                return Status::InvalidArgument("invalid WAL segment publication range");
            std::lock_guard<std::mutex> metadata_lock(wal_metadata_mu_);
            try {
                const auto states = versions_.WalGenerations();
                const auto found = states.find(generation);
                if (found == states.end() || found->second.obsolete)
                    return Status::Corruption(
                        "WAL segment publication references an absent/obsolete generation");
                const uint64_t current = found->second.highest_segment;
                if (last_segment <= current) return Status::OK();
                if (current == (std::numeric_limits<uint32_t>::max)() ||
                    first_segment > current + 1)
                    return Status::Corruption("WAL segment publication would create a gap");
                const uint64_t first_to_commit =
                    std::max<uint64_t>(first_segment, current + 1);
                VersionEdit edit;
                for (uint64_t segment = first_to_commit;
                    segment <= static_cast<uint64_t>(last_segment); ++segment) {
                    edit.AddWalGeneration(
                        VersionEdit::WalGenerationAction::kPublishSegment,
                        generation, static_cast<uint32_t>(segment));
                }
                return versions_.LogAndApply(&edit, {});
            }
            catch (const std::exception& e) {
                return Status::IOError(std::string("WAL segment metadata commit failed: ") + e.what());
            }
            catch (...) {
                return Status::IOError("WAL segment metadata commit failed");
            }
        }

        Status CommitWalDurableBoundary(uint64_t generation,
            uint32_t segment, uint64_t durable_size, uint64_t last_sequence) {
            if (durable_size == 0) return last_sequence == 0
                ? Status::OK() : Status::InvalidArgument("empty WAL boundary has a sequence");
            if (last_sequence == 0 || last_sequence > kMaxAssignableSequenceNumber)
                return Status::Corruption("WAL durable boundary has no valid last sequence");
            std::lock_guard<std::mutex> metadata_lock(wal_metadata_mu_);
            bool edit_attempted = false;
            try {
                const auto states = versions_.WalGenerations();
                const auto found = states.find(generation);
                if (found == states.end() || found->second.obsolete ||
                    segment > found->second.highest_segment)
                    return Status::Corruption(
                        "WAL durable boundary references an absent/obsolete/unpublished segment");
                const auto old = found->second.durable_segments.find(segment);
                if (old != found->second.durable_segments.end() &&
                    old->second.has_durable_boundary) {
                    const uint64_t old_size = old->second.durable_size;
                    const uint64_t old_sequence = old->second.last_sequence;
                    if (durable_size < old_size && last_sequence <= old_sequence) {
                        wal_manifest_noop_batches_.fetch_add(1, std::memory_order_relaxed);
                        return Status::OK(); // 较旧的 Sync 回调晚于较新的回调到达
                    }
                    if (durable_size == old_size && last_sequence == old_sequence) {
                        wal_manifest_noop_batches_.fetch_add(1, std::memory_order_relaxed);
                        return Status::OK(); // 同一稳定前缀的重复 Sync
                    }
                    if (durable_size <= old_size || last_sequence <= old_sequence)
                        return Status::Corruption(
                            "WAL durable size/sequence boundary did not advance together");
                }
                VersionEdit edit;
                edit.AddWalDurableBoundary(generation, segment, durable_size, last_sequence);
                wal_manifest_edit_attempts_.fetch_add(1, std::memory_order_relaxed);
                edit_attempted = true;
                const Status commit_status = versions_.LogAndApply(&edit, {});
                if (commit_status.ok())
                    wal_manifest_edit_successes_.fetch_add(1, std::memory_order_relaxed);
                else
                    wal_manifest_edit_failures_.fetch_add(1, std::memory_order_relaxed);
                return commit_status;
            }
            catch (const std::exception& e) {
                if (edit_attempted)
                    wal_manifest_edit_failures_.fetch_add(1, std::memory_order_relaxed);
                return Status::IOError(std::string("WAL durable-boundary commit failed: ") + e.what());
            }
            catch (...) {
                if (edit_attempted)
                    wal_manifest_edit_failures_.fetch_add(1, std::memory_order_relaxed);
                return Status::IOError("WAL durable-boundary commit failed");
            }
        }

        // 将 worker 当前 ready 的同代际 ordinal 连续前缀折叠为一个 VersionEdit。
        // 同一 segment 只保留本批最新 boundary；不同 segment 仍分别写入 tag8，
        // 由 VersionSet 在同一次 MANIFEST Append+Sync 中校验整个最终状态。
        Status CommitWalDurableBoundaries(
            const std::vector<WalBoundaryDescriptor>& descriptors) {
            if (descriptors.empty()) return Status::InvalidArgument(
                "empty WAL durable-boundary commit batch");
            // 单 descriptor 保留原单边界快路径，避免每个常见 singleton batch
            // 额外分配 folded vector；真实 Edit/no-op 仍由该 helper 统一计数。
            if (descriptors.size() == 1) {
                const auto& descriptor = descriptors.front();
                return CommitWalDurableBoundary(descriptor.generation,
                    descriptor.segment, descriptor.durable_size,
                    descriptor.last_sequence);
            }
            const uint64_t generation = descriptors.front().generation;
            if (generation == 0) return Status::Corruption(
                "WAL durable-boundary batch has no generation");

            std::lock_guard<std::mutex> metadata_lock(wal_metadata_mu_);
            bool edit_attempted = false;
            try {
                const auto states = versions_.WalGenerations();
                const auto found = states.find(generation);
                if (found == states.end() || found->second.obsolete)
                    return Status::Corruption(
                        "WAL durable-boundary batch references an absent/obsolete generation");

                std::vector<VersionEdit::WalDurableBoundary> folded;
                folded.reserve(descriptors.size());
                uint64_t previous_ordinal = 0;
                bool have_previous = false;

                for (const auto& descriptor : descriptors) {
                    if (descriptor.generation != generation ||
                        descriptor.ordinal == 0 ||
                        (have_previous && (previous_ordinal ==
                            (std::numeric_limits<uint64_t>::max)() ||
                            descriptor.ordinal != previous_ordinal + 1)))
                        return Status::Corruption(
                            "WAL durable-boundary batch is not one generation's contiguous ordinal prefix");
                    if (descriptor.segment > found->second.highest_segment)
                        return Status::Corruption(
                            "WAL durable-boundary batch references an unpublished segment");
                    if (descriptor.durable_size == 0 || descriptor.last_sequence == 0 ||
                        descriptor.last_sequence > kMaxAssignableSequenceNumber)
                        return Status::Corruption(
                            "WAL durable-boundary batch contains an invalid byte/sequence boundary");
                    auto current = std::find_if(folded.begin(), folded.end(),
                        [&descriptor](const auto& boundary) {
                            return boundary.segment == descriptor.segment;
                        });
                    uint64_t old_size = 0;
                    uint64_t old_sequence = 0;
                    bool has_old = false;
                    if (current != folded.end()) {
                        old_size = current->durable_size;
                        old_sequence = current->last_sequence;
                        has_old = true;
                    }
                    else {
                        const auto old = found->second.durable_segments.find(
                            descriptor.segment);
                        if (old != found->second.durable_segments.end() &&
                            old->second.has_durable_boundary) {
                            old_size = old->second.durable_size;
                            old_sequence = old->second.last_sequence;
                            has_old = true;
                        }
                    }

                    if (has_old) {
                        if (descriptor.durable_size == old_size &&
                            descriptor.last_sequence == old_sequence) {
                            // FinalSync/重复 Sync 可以再次发布同一稳定前缀。
                        }
                        else if (descriptor.durable_size < old_size &&
                            descriptor.last_sequence <= old_sequence) {
                            // 该 descriptor 已被 MANIFEST 中更高的同段 boundary 覆盖。
                        }
                        else if (descriptor.durable_size <= old_size ||
                            descriptor.last_sequence <= old_sequence) {
                            return Status::Corruption(
                                "WAL durable size/sequence boundary did not advance together");
                        }
                        else if (current != folded.end()) {
                            current->durable_size = descriptor.durable_size;
                            current->last_sequence = descriptor.last_sequence;
                        }
                        else {
                            folded.push_back({ generation, descriptor.segment,
                                descriptor.durable_size, descriptor.last_sequence });
                        }
                    }
                    else {
                        folded.push_back({ generation, descriptor.segment,
                            descriptor.durable_size, descriptor.last_sequence });
                    }

                    previous_ordinal = descriptor.ordinal;
                    have_previous = true;
                }

                if (folded.empty()) {
                    wal_manifest_noop_batches_.fetch_add(1, std::memory_order_relaxed);
                    return Status::OK();
                }
                VersionEdit edit;
                for (const auto& boundary : folded) {
                    edit.AddWalDurableBoundary(boundary.generation, boundary.segment,
                        boundary.durable_size, boundary.last_sequence);
                }
                wal_manifest_edit_attempts_.fetch_add(1, std::memory_order_relaxed);
                edit_attempted = true;
                const Status commit_status = versions_.LogAndApply(&edit, {});
                if (commit_status.ok())
                    wal_manifest_edit_successes_.fetch_add(1, std::memory_order_relaxed);
                else
                    wal_manifest_edit_failures_.fetch_add(1, std::memory_order_relaxed);
                return commit_status;
            }
            catch (const std::exception& e) {
                if (edit_attempted)
                    wal_manifest_edit_failures_.fetch_add(1, std::memory_order_relaxed);
                return Status::IOError(std::string(
                    "WAL durable-boundary batch commit failed: ") + e.what());
            }
            catch (...) {
                if (edit_attempted)
                    wal_manifest_edit_failures_.fetch_add(1, std::memory_order_relaxed);
                return Status::IOError("WAL durable-boundary batch commit failed");
            }
        }

        Status PreferManifestWorkerFailure(Status fallback) const {
            const Status worker_failure = manifest_worker_.GetFailure();
            return worker_failure.ok() ? fallback : worker_failure;
        }

        WAL::MetadataCallbacks MakeWalMetadataCallbacks(uint64_t generation) {
            WAL::MetadataCallbacks callbacks;
            callbacks.generation = generation;
            callbacks.publish_segments = [this, generation](
                uint32_t first_segment, uint32_t last_segment) {
                return CommitWalSegmentRange(generation, first_segment, last_segment);
            };
            callbacks.durable_boundary = [this, generation](
                uint32_t segment, uint64_t durable_size, uint64_t last_sequence) {
                return CommitWalDurableBoundary(generation, segment, durable_size, last_sequence);
            };
            callbacks.reserve_boundary = [this, generation](
                WalBoundaryQueue::Reservation* reservation) {
                constexpr size_t kDescriptorAccountingBytes =
                    sizeof(WalBoundaryDescriptor) + sizeof(WalGroupCompletion) + 64;
                return manifest_worker_.Reserve(generation,
                    kDescriptorAccountingBytes, reservation);
            };
            callbacks.wait_generation_drained = [this](uint64_t id) {
                manifest_worker_.WaitGenerationDrained(id);
                return manifest_worker_.GetFailure();
            };
            return callbacks;
        }

        Status CreateTrackedWalGeneration(uint64_t generation,
            uint64_t initial_sequence, uint64_t legacy_max_generation,
            bool fresh_database, std::unique_ptr<WAL>* wal_out) {
            if (!wal_out || generation == 0)
                return Status::InvalidArgument("invalid tracked WAL generation creation");
            wal_out->reset();
            const std::string path = opt_.db_path + "/WAL-" +
                std::to_string(generation) + ".log";
            std::unique_ptr<WritableFile> initial_file;
            // CreateFileDurable：临时名创建 + 原子 rename，Windows 下目录项落盘；
            // 目标已存在则 fail-closed（fresh 代际号不应已存在）。
            Status st = FileSystem::Default()->CreateFileDurable(path, &initial_file);
            if (!st.ok()) return st;
            initial_file.reset();
            st = FileSystem::Default()->SyncDir(opt_.db_path);
            if (!st.ok()) return st;

            VersionEdit edit;
            if (!versions_.WalTrackingEnabled())
                edit.EnableWalTracking(legacy_max_generation);
            else if (versions_.WalLegacyMaxGeneration() != legacy_max_generation)
                return Status::Corruption("WAL legacy cutoff changed during generation creation");
            edit.AddWalGeneration(VersionEdit::WalGenerationAction::kCreate,
                generation, 0);
            if (fresh_database) edit.SetLogNumber(generation);
            {
                std::lock_guard<std::mutex> metadata_lock(wal_metadata_mu_);
                st = versions_.LogAndApply(&edit, {});
            }
            if (!st.ok()) {
                if (versions_.CommitStateUncertain())
                    superversion_publish_failed_.store(true, std::memory_order_release);
                return st;
            }

            try {
                auto created = std::make_unique<WAL>(path, opt_.sync_wal,
                    initial_sequence, opt_.collect_write_path_stats,
                    MakeWalTuning(opt_), false, MakeWalMetadataCallbacks(generation));
                if (!created->OpenStatus().ok()) {
                    st = created->OpenStatus();
                    created.reset();
                    superversion_publish_failed_.store(true, std::memory_order_release);
                    return st;
                }
                *wal_out = std::move(created);
                return Status::OK();
            }
            catch (const std::exception& e) {
                superversion_publish_failed_.store(true, std::memory_order_release);
                return Status::IOError(std::string("construct tracked WAL: ") + e.what());
            }
            catch (...) {
                superversion_publish_failed_.store(true, std::memory_order_release);
                return Status::IOError("construct tracked WAL");
            }
        }

        Status AddWalObsoleteGenerations(VersionEdit* edit, uint64_t replay_floor) {
            if (!edit || replay_floor == 0 || !versions_.WalTrackingEnabled())
                return Status::OK();
            try {
                const auto states = versions_.WalGenerations();
                for (const auto& [generation, state] : states) {
                    if (!state.obsolete && generation < replay_floor)
                        edit->AddWalGeneration(
                            VersionEdit::WalGenerationAction::kObsolete, generation, 0);
                }
                return Status::OK();
            }
            catch (const std::exception& e) {
                return Status::IOError(std::string("prepare obsolete WAL metadata: ") + e.what());
            }
            catch (...) {
                return Status::IOError("prepare obsolete WAL metadata");
            }
        }

        // 构造函数：保持成员声明顺序（block_cache_ 必须先于 versions_）。
        Impl(Options opt, bool read_only)
            : read_only_(read_only),
              opt_(std::move(opt)),
              block_cache_(std::make_shared<ShardedLRUCache>(
                  opt_.block_cache_capacity, opt_.block_cache_shard_bits)),
              versions_(opt_.db_path, opt_, block_cache_),
              manifest_worker_({ 256, 256 * 1024 },
                  [this](const std::vector<WalBoundaryDescriptor>& descriptors) {
                      // 测试钩子位于真实 DB batch commit helper 之前；暂停期间不持有
                      // queue/metadata/VersionSet 锁，其他 strict 写者可继续 Sync 并排队。
                      if (g_pause_next_wal_manifest_batch.exchange(
                              false, std::memory_order_acq_rel)) {
                          std::unique_lock pause_lock(g_wal_manifest_batch_pause_mu);
                          g_wal_manifest_batch_pause_entered.store(
                              true, std::memory_order_release);
                          g_wal_manifest_batch_pause_cv.notify_all();
                          g_wal_manifest_batch_pause_cv.wait(pause_lock, [] {
                              return g_wal_manifest_batch_pause_release.load(
                                  std::memory_order_acquire);
                          });
                      }
                      // boundary 已从 WAL 同步 callback 移入异步 worker；计时仍需
                      // 归属原有写路径指标，保持调用数、采样分母和耗时口径连续。
                      ScopedDurationRecorder boundary_timer(
                          &stats_.wal_durable_boundary, opt_.collect_write_path_stats);
                      ScopedDurationRecorder metadata_timer(
                          &stats_.wal_metadata_commit, opt_.collect_write_path_stats);
                      return CommitWalDurableBoundaries(descriptors);
                  },
                  [this](const Status&) {
                      // MANIFEST durable-boundary 提交失败后，冻结 DB 的全部后续变更；
                      // 不能让未确认的 WAL group 之后还有更高写入被继续确认。
                      superversion_publish_failed_.store(true, std::memory_order_release);
                  }, opt_.wal_manifest_max_batch_descriptors,
                  opt_.wal_manifest_batch_wait_us) {
            if (!read_only_) {
                const Status worker_status = manifest_worker_.Start();
                if (!worker_status.ok())
                    throw std::runtime_error("start WAL manifest worker: " + worker_status.ToString());
            }
        }
    };

    // ============================================================================
    // 构造与析构
    // ============================================================================

    // 功能: 打开（或创建）数据库：取目录锁 → 校验选项 → Recover 回放 MANIFEST
    //       → 重放 WAL 到 memtable → 打开活动 WAL → 发布首个 SuperVersion
    //       → 启动后台调度线程。
    // 原理: 恢复顺序是正确性关键——MANIFEST 先重建"哪些 SST 已固化到哪个
    //       sequence"，WAL 只重放比 manifest_sequence 更新的记录；两者互补
    //       且不重叠，保证幂等（重复打开同一目录得到相同状态）。
    // 参数: opt 全量配置（背压阈值、memtable 大小、线程数、P1 开关等）。
    // 返回: 无（失败抛异常，栈上 CtorLockGuard 自动释放已取得的目录锁）。
    // 线程安全: 构造期间单线程；构造完成后各接口方可并发调用。
    // 注意: 成员初始化顺序即声明顺序（见 db.h）：impl_->block_cache_ 必须先于
    //       impl_->versions_ 构造；任何一步失败都不能登记 g_open_dirs。
    //       ★ 构造中途抛异常时 ~DB() 不执行（C++ 仅析构已构造成员），故目录锁
    //       不能依赖 ~DB 释放——加锁成功后即装栈上 CtorLockGuard，栈展开兜底。
    // 公有读写构造：委托全量构造（read_only=false），行为与既有版本逐字节一致。
    DB::DB(Options opt) : DB(std::move(opt), false) {
    }

    // B.6 只读打开工厂：库目录必须已存在（构造内校验），失败抛异常不留半开状态。
    std::unique_ptr<DB> DB::OpenReadOnly(Options opt) {
        return std::unique_ptr<DB>(new DB(std::move(opt), true));
    }

    // WAL-D2: legacy WAL tracking 显式迁移入口。
    // 普通 Open 对含数据的 legacy 库 fail-closed 拒开（见构造函数 legacy 分支闸门），
    // 只有本入口允许把 legacy 库升级为 MANIFEST-tracked WAL：等价于置
    // opt.migrate_legacy_wal_tracking=true 后正常打开。迁移在目录锁独占下进行；
    // 幂等——对已 tracking 的库等价于普通 Open。失败抛异常，栈上守卫释放目录锁。
    std::unique_ptr<DB> DB::MigrateLegacyWalTracking(Options opt) {
        opt.migrate_legacy_wal_tracking = true;
        return std::unique_ptr<DB>(new DB(std::move(opt), false));
    }

    // B.6 全量构造：read_only=true 时跳过建目录/LOCK/进程内登记/活动 WAL/
    // 后台线程，恢复全程零文件改动（详见各分支注释与 OpenReadOnly 声明）。
    DB::DB(Options opt, bool read_only)
        : impl_(std::make_unique<Impl>(std::move(opt), read_only)) {
        const auto recovery_total_started = std::chrono::steady_clock::now();

        // 在启动后台线程/打开 WAL 前配置高频阶段计时器；之后采样间隔只读。
        impl_->stats_.write_latency.SetSamplingInterval(
            impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.flush_latency.SetSamplingInterval(1);
        impl_->stats_.flush_build_latency.SetSamplingInterval(1);
        impl_->stats_.compaction_latency.SetSamplingInterval(1);
        // Flush/Compaction 锁事件远少于前台写入；全量采样才能避免短 Profile
        // 在 1/64 抽样下出现 eligible>0 但 samples=0，且额外开销局限于维护锁路径。
        for (AtomicLatencyHistogram* histogram : {
            &impl_->stats_.flush_mutex_wait_latency, &impl_->stats_.flush_mutex_hold_latency,
            &impl_->stats_.compaction_mutex_wait_latency,
            &impl_->stats_.compaction_mutex_hold_latency })
            histogram->SetSamplingInterval(1);
        impl_->stats_.capacity_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.capacity_mutex_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.capacity_recheck_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.capacity_fast_check.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.capacity_stop_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.capacity_slowdown_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.capacity_compaction_backlog_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.write_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.write_lock_hold.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_lock_hold.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.completion_lock_hold.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.wal_append.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_add.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.rotation.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.rotation_write_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.rotation_memtable_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.rotation_file_number_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_global_accounting.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_flat_global_accounting.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.write_commit_accounting.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.wal_encode.SetSamplingInterval(
            impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.wal_metadata_commit.SetSamplingInterval(
            impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.wal_group_commit_wait.SetSamplingInterval(
            impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.wal_cas_batch_wait.SetSamplingInterval(
            impl_->opt_.write_path_stats_sample_every);
        for (AtomicDurationCounter* stage : {
            &impl_->stats_.wal_cas_node_acquire, &impl_->stats_.wal_cas_node_recycle,
            &impl_->stats_.wal_cas_enqueue_reserve,
            &impl_->stats_.wal_cas_enqueue_link, &impl_->stats_.wal_cas_queue_drain,
            &impl_->stats_.wal_cas_batch_assemble, &impl_->stats_.wal_cas_hole_wait,
            &impl_->stats_.wal_io_mutex_wait, &impl_->stats_.wal_batch_buffer_build,
            &impl_->stats_.wal_prepare_write, &impl_->stats_.wal_durable_boundary })
            stage->SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        // 高频微阶段使用与外层写路径相同的采样间隔；每项独立维护 eligible 分母。
        impl_->stats_.checkpoint_gate_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.completion_prepare.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.completion_prepare_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.completion_prepare_reserve.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.completion_publish.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.completion_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.completion_range_update.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.ryw_cache_miss_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.write_batch_accounting.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.read_your_writes_publish.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_key_encode.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_shard_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_skiplist_search.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_skiplist_node_create.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_skiplist_node_link.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_skiplist_random_height.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_skiplist_node_initialize.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_skiplist_node_copy.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_skiplist_accounting.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_arena_fast_allocate.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_arena_standard_block_allocate.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_arena_large_object_allocate.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_flat_chunk_allocate.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_meta_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_meta_append.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_flat_record_append.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_flat_run_merge.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_flat_snapshot_publish.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.memtable_flat_index_accounting.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.rotation_lock_wait.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.rotation_prepare.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.rotation_commit.SetSamplingInterval(impl_->opt_.write_path_stats_sample_every);
        // 调度投递是低频阶段，按每次事件全采样；沿用写入 1/64 会在
        // 常见短 Soak（投递次数 < 64）中得到零样本，无法归因调度提交成本。
        impl_->stats_.flush_schedule_submit.SetSamplingInterval(1);
        impl_->stats_.compaction_schedule_submit.SetSamplingInterval(1);
        impl_->stats_.compaction_input_read.SetSamplingInterval(
            impl_->opt_.write_path_stats_sample_every);
        impl_->stats_.compaction_output_build.SetSamplingInterval(
            impl_->opt_.write_path_stats_sample_every);

        if (impl_->read_only_) {
            // 只读: 不创建目录；目录不存在直接拒开（零文件改动契约）。
            Status st_exists = FileSystem::Default()->FileExists(impl_->opt_.db_path);
            if (!st_exists.ok())
                throw std::runtime_error("open read-only db dir: " + st_exists.ToString());
            // 只读实例不取 LOCK、不登记 g_open_dirs，可与读写实例并存。
        }
        else {
            Status st_dir = FileSystem::Default()->CreateDirIfMissing(impl_->opt_.db_path);
            if (!st_dir.ok())
                throw std::runtime_error("create db dir: " + st_dir.ToString());
            impl_->lock_key_ = CanonicalDbPath(impl_->opt_.db_path);
        }

        // 在预留进程内 key 或打开 LOCK 之前安装回滚。
        // POSIX fcntl 锁与进程关联：打开第二个 fd 再解锁，可能释放本进程中
        // 第一个 DB 实例的锁。
        CtorLockGuard ctor_lock_guard{
            &impl_->lock_handle_, &impl_->lock_registered_, &impl_->lock_key_ };
        if (!impl_->read_only_) {
            {
                std::lock_guard lk(g_open_dirs_mu);
                if (g_open_dirs.find(impl_->lock_key_) != g_open_dirs.end())
                    throw std::runtime_error(
                        "db dir already opened in this process: " + impl_->opt_.db_path);
                g_open_dirs.emplace(impl_->lock_key_, 1);
                impl_->lock_registered_ = true;
            }
            // 在 LockFile 之前先做进程内预占：同进程的第二次打开必须被拒绝，
            // 不能让它为同一个 fcntl 锁再打开/关闭一个 fd。
            Status st_lock = FileSystem::Default()->LockFile(impl_->opt_.db_path + "/LOCK",
                &impl_->lock_handle_);
            if (!st_lock.ok())
                throw std::runtime_error(
                    "lock db dir (already opened by another process?): " + st_lock.ToString());
        }

        // 选项合法性校验（错误分支）：stop 阈值必须为正且 >= slowdown，
        // 后台周期为正，tiered 扇出 >= 2，线程数 >= 1，bloom bits 在
        // [1,30] 区间（30 为 bits_per_key 上限，防止 filter 块膨胀），
        // backlog 上限非 0。任何一项不满足立即拒绝打开，避免运行期除零/死等。
        if (impl_->opt_.immutable_stop_threshold == 0 ||
            impl_->opt_.immutable_slowdown_threshold > impl_->opt_.immutable_stop_threshold ||
            impl_->opt_.bg_interval_ms <= 0 ||
            impl_->opt_.tiered_fanout < 2 || impl_->opt_.hybrid_leveled_from < 1 ||
            impl_->opt_.flush_threads < 1 || impl_->opt_.compaction_threads < 1 ||
            impl_->opt_.bloom_bits_min < 1 || impl_->opt_.bloom_bits_max < impl_->opt_.bloom_bits_min ||
            impl_->opt_.bloom_bits_max > 30 || impl_->opt_.max_compaction_backlog == 0)
            throw std::invalid_argument("invalid immutable queue, background, compaction, or bloom options");
        // 分片数必须为 2 的幂（0 表示自动选择）：位与判幂，哈希取模用掩码。
        if (impl_->opt_.memtable_shards != 0 &&
            (impl_->opt_.memtable_shards & (impl_->opt_.memtable_shards - 1)) != 0)
            throw std::invalid_argument("memtable_shards must be a power of 2");

        // 过滤器遥测（单库级）：tuned_bits 是当前 bloom bits 的原子镜像，
        // 由 RetuneFilter 按假阳性窗口调整，建 SST 时读取（见 TableBuildOptions）。
        impl_->filter_telemetry_ = std::make_shared<FilterTelemetry>();
        impl_->filter_telemetry_->tuned_bits.store(std::max(1, impl_->opt_.bloom_bits_per_key),
            std::memory_order_relaxed);
        impl_->filter_policy_ = MakeFilterPolicy(impl_->opt_.filter_kind);
        impl_->versions_.SetFilterTelemetry(impl_->filter_telemetry_.get());
        impl_->policy_ = MakeCompactionPolicy(impl_->opt_.compaction_style);
        // Compaction 细分阶段计时器指向 DB 生命周期内的 AtomicStats；
        // 由具体内置执行器在构造期接收，不扩展 CompactionIO 虚表，避免 ABI 变化。
        CompactionPhaseMetrics compaction_metrics;
        compaction_metrics.input_read = &impl_->stats_.compaction_input_read;
        compaction_metrics.merge_pipeline = &impl_->stats_.compaction_merge_pipeline;
        compaction_metrics.output_open = &impl_->stats_.compaction_output_open;
        compaction_metrics.output_build = &impl_->stats_.compaction_output_build;
        compaction_metrics.output_sync = &impl_->stats_.compaction_output_sync;
        compaction_metrics.enabled = impl_->opt_.collect_write_path_stats;
        compaction_metrics.output_finish = &impl_->stats_.compaction_output_finish;
        // 开关分派: pipelined_compaction_io=true（默认）时读下一块与写上一块
        // 流水线重叠；false 走同步 I/O，作 A/B 对照与回退路径。
        if (impl_->opt_.pipelined_compaction_io) {
            auto io = std::make_unique<PipelinedCompactionIO>();
            io->SetPhaseMetrics(compaction_metrics);
            impl_->compaction_io_ = std::move(io);
        }
        else {
            auto io = std::make_unique<SyncCompactionIO>();
            io->SetPhaseMetrics(compaction_metrics);
            impl_->compaction_io_ = std::move(io);
        }
        // C.2: 后台写限速（0=不限速，默认既有行为）。
        impl_->rate_limiter_.SetRate(impl_->opt_.background_write_rate);
        impl_->compaction_io_->SetRateLimiter(&impl_->rate_limiter_);
        // D.1: 无回调且设了 log_path 时构造文件 logger（打开失败内部回退 stderr）。
        if (!impl_->opt_.logger && !impl_->opt_.log_path.empty())
            impl_->file_logger_ = std::make_unique<FileLogger>(impl_->opt_.log_path);

        // 关键: 恢复第一步——回放 MANIFEST（VersionEdit 日志）重建 VersionSet：
        // 各层 SST 清单、last_sequence、log_number。此时尚无 WAL 重放。
        const auto manifest_recovery_started = std::chrono::steady_clock::now();
        auto st = impl_->versions_.Recover(impl_->read_only_);
        if (!st.ok()) throw std::runtime_error("VersionSet recover: " + st.ToString());
        impl_->stats_.recovery_manifest_ns = ElapsedNanos(manifest_recovery_started);
        if (const auto recovered_version = impl_->versions_.Current()) {
            for (const auto& level : recovered_version->levels) {
                impl_->stats_.recovery_sst_files += level.size();
                for (const auto& file : level)
                    impl_->stats_.recovery_sst_bytes += file.file_size;
            }
        }

        // MANIFEST 中的最大序列号必须落在 internal key 可表达的 56 位写入域内；
        // kMaxSequenceNumber 本身保留为隐式读快照的探测哨兵。
        const uint64_t manifest_sequence = impl_->versions_.LastSequence();
        if (manifest_sequence > kMaxAssignableSequenceNumber)
            throw std::runtime_error("sequence number space exhausted");

        // 构造期单线程，relaxed 足够；发布 SuperVersion 前会再更新。
        impl_->seq_.store(manifest_sequence, std::memory_order_relaxed);
        // C0.1: 完成水位与恢复起点同步（WAL 重放完成后在下方按最终值刷新）。
        impl_->completed_seq_.store(manifest_sequence, std::memory_order_relaxed);
        impl_->next_expected_ = manifest_sequence + 1;

        // 收集目录中的 WAL：兼容旧版单文件 "wal.log"（代际 0）、
        // "WAL-<代际>.log"，以及预算换段的 "WAL-<代际>_<段号>.log"。
        // 先按代际、再按段号排序，重放必须从旧到新。
        const auto wal_scan_started = std::chrono::steady_clock::now();
        std::vector<std::string> children;
        st = FileSystem::Default()->GetChildren(impl_->opt_.db_path, &children);
        if (!st.ok()) throw std::runtime_error("list WAL files: " + st.ToString());
        const bool legacy_wal_exists = std::find(children.begin(), children.end(),
            "wal.log") != children.end();
        struct WalRef {
            uint64_t generation = 0;
            uint32_t segment = 0;
            std::string name;
        };
        std::vector<WalRef> wal_generations;
        // 循环意图: 挑出所有合法 WAL 文件名；非法名字直接忽略。
        for (const auto& child : children) {
            WalFileName parsed;
            if (ParseWalName(child, &parsed)) {
                wal_generations.push_back(
                    { parsed.generation, parsed.segment, child });
            }
            else if (child.rfind("WAL-", 0) == 0 && child.size() >= 8 &&
                child.compare(child.size() - 4, 4, ".log") == 0) {
                // 占用保留 WAL 命名空间但格式不正确的文件不能被静默忽略：
                // 它可能含有已确认数据的唯一副本。
                throw std::runtime_error("malformed WAL segment filename: " + child);
            }
        }
        std::sort(wal_generations.begin(), wal_generations.end(),
            [](const WalRef& a, const WalRef& b) {
                if (a.generation != b.generation) return a.generation < b.generation;
                return a.segment < b.segment;
            });
        for (size_t i = 1; i < wal_generations.size(); ++i) {
            if (wal_generations[i - 1].generation == wal_generations[i].generation &&
                wal_generations[i - 1].segment == wal_generations[i].segment)
                throw std::runtime_error("duplicate WAL generation/segment identity");
        }

        // minimum_log: MANIFEST 记录的"仍需重放的最小 WAL 代际"。
        // 一致性校验（错误分支）：MANIFEST 引用了不存在的 WAL 代际，或库有
        // 数据（sequence != 0）却找不到任何 WAL，都说明目录被破坏/误删，
        // 必须拒绝打开而不是静默丢数据。同一代际的任意一段都算该代际还在。
        const uint64_t minimum_log = impl_->versions_.LogNumber();

        // 启用 MANIFEST tracking 时，它对回放范围内每个新格式代际都是权威。
        // 目录枚举可能发现空 prebuild 孤儿，但绝不能重建缺失的高水位，
        // 也不能静默接受缺失的已发布段。
        const bool wal_tracking_enabled = impl_->versions_.WalTrackingEnabled();
        const auto tracked_wal_generations = impl_->versions_.WalGenerations();
        if (wal_tracking_enabled) {
            const uint64_t legacy_max_generation =
                impl_->versions_.WalLegacyMaxGeneration();
            bool has_active_tracked_generation = false;
            const auto find_wal = [&wal_generations](uint64_t generation,
                uint32_t segment) {
                return std::lower_bound(wal_generations.begin(), wal_generations.end(),
                    std::make_pair(generation, segment),
                    [](const WalRef& entry, const std::pair<uint64_t, uint32_t>& key) {
                        if (entry.generation != key.first)
                            return entry.generation < key.first;
                        return entry.segment < key.second;
                    });
            };
            const auto probe_size = [this](const WalRef& entry) -> uint64_t {
                std::unique_ptr<RandomAccessFile> file;
                const std::string path = impl_->opt_.db_path + "/" + entry.name;
                const Status st = FileSystem::Default()->NewRandomAccessFile(path, &file);
                if (!st.ok())
                    throw std::runtime_error("cannot inspect MANIFEST-tracked WAL " +
                        path + ": " + st.ToString());
                return file->Size();
            };

            for (const auto& [generation, state] : tracked_wal_generations) {
                if (state.obsolete) {
                    if (generation >= minimum_log)
                        throw std::runtime_error(
                            "MANIFEST marks a WAL generation obsolete before replay floor");
                    continue;
                }
                has_active_tracked_generation = true;
                if (generation < minimum_log)
                    throw std::runtime_error(
                        "MANIFEST retains an active WAL generation below replay floor");

                for (uint64_t segment = 0;
                    segment <= static_cast<uint64_t>(state.highest_segment); ++segment) {
                    const auto found = find_wal(generation,
                        static_cast<uint32_t>(segment));
                    if (found == wal_generations.end() ||
                        found->generation != generation ||
                        found->segment != segment)
                        throw std::runtime_error(
                            "MANIFEST-tracked WAL generation is missing a published segment");
                    const uint64_t actual_size = probe_size(*found);
                    const auto boundary = state.durable_segments.find(
                        static_cast<uint32_t>(segment));
                    if (boundary != state.durable_segments.end() &&
                        boundary->second.has_durable_boundary &&
                        actual_size < boundary->second.durable_size)
                        throw std::runtime_error(
                            "MANIFEST-tracked WAL is shorter than its durable boundary");
                }
            }
            if (!has_active_tracked_generation)
                throw std::runtime_error(
                    "MANIFEST enables WAL tracking but has no active replay generation");

            // 高于 MANIFEST 高水位的段，或 MANIFEST 中不存在的新代际，
            // 可能是空的 prebuild/创建中止孤儿。此类文件若非空，可能含有
            // 从未提交进权威 WAL 集合的数据，因此拒绝猜测。
            wal_generations.erase(std::remove_if(wal_generations.begin(),
                wal_generations.end(), [&](const WalRef& entry) {
                    const auto tracked = tracked_wal_generations.find(entry.generation);
                    bool uncommitted = false;
                    if (tracked != tracked_wal_generations.end()) {
                        if (tracked->second.obsolete) return false;
                        uncommitted = entry.segment > tracked->second.highest_segment;
                    }
                    else {
                        // 高于 legacy cutoff 的代际只有在回放范围内才可疑。
                        // durable replay floor 前进之后，快照 compaction 可能省略
                        // 其过期事件，而延迟的文件回收仍把旧 WAL 文件留在磁盘上。
                        uncommitted = entry.generation > legacy_max_generation &&
                            entry.generation >= minimum_log;
                    }
                    if (!uncommitted) return false;
                    if (probe_size(entry) != 0)
                        throw std::runtime_error(
                            "nonempty WAL file is not declared by MANIFEST tracking metadata");
                    return true;
                }), wal_generations.end());
        }

        // 段索引在一个 WAL 代际内连续分配。缺失的中间段不得静默跳过：
        // 后续段仍可能有递增序列号，仅靠序列号校验发现不了丢失的记录。
        // 低于 MANIFEST replay floor 的旧代际已过期，无需检查。
        for (size_t first = 0; first < wal_generations.size();) {
            size_t last = first + 1;
            while (last < wal_generations.size() &&
                wal_generations[last].generation == wal_generations[first].generation)
                ++last;
            if (wal_generations[first].generation >= minimum_log) {
                uint64_t expected_segment = 0;
                for (size_t i = first; i < last; ++i) {
                    if (wal_generations[i].segment != expected_segment)
                        throw std::runtime_error(
                            "WAL generation has a missing segment; refusing incomplete recovery");
                    expected_segment = static_cast<uint64_t>(wal_generations[i].segment) + 1;
                }
            }
            first = last;
        }

        if (minimum_log != 0 && std::none_of(wal_generations.begin(),
            wal_generations.end(), [minimum_log](const WalRef& entry) {
                return entry.generation == minimum_log;
            }))
            throw std::runtime_error("MANIFEST references a missing WAL generation");
        // replay floor 为 0 表示 legacy wal.log 仍是最老的必需代际。
        // 存在更新的编号代际并不取代它：legacy 文件可能含有首个 flush 提交前
        // 轮转的 immutable 表中已确认的记录。只回放后续 WAL 会接受序列空洞
        // 并静默丢掉这些更早的记录。
        if (minimum_log == 0 && !legacy_wal_exists &&
            (!wal_generations.empty() || manifest_sequence != 0))
            throw std::runtime_error(
                "database is missing its referenced legacy WAL generation");

        // 构造重放清单：只取 >= minimum_log 的代际（更旧的已被 flush 固化，
        // 其 WAL 已可删除）。全新空库（无 MANIFEST 数据且无 WAL）补一个
        // 代际 0 的 wal.log 作为首个活动日志。
        struct WalInput {
            uint64_t generation = 0;
            uint32_t segment = 0;
            std::string path;
        };
        std::vector<WalInput> wal_inputs;
        if (legacy_wal_exists && minimum_log == 0)
            wal_inputs.push_back({ 0, 0, impl_->opt_.db_path + "/wal.log" });
        for (const auto& entry : wal_generations) {
            if (minimum_log == 0 || entry.generation >= minimum_log)
                wal_inputs.push_back({ entry.generation, entry.segment,
                    impl_->opt_.db_path + "/" + entry.name });
        }
        // 全新的空数据库没有可回放的 WAL 记录。不要在 wal.log 存在之前
        // 虚构一个输入：活动 WAL 在恢复之后于下方创建。非空 MANIFEST 引用的
        // 缺失 WAL 已在上方被拒绝，绝不会被当作合成的。
        // 一次性探测 WAL 逻辑大小。预建的未来段是合法的零长度文件；
        // 只有非空的后续文件才能证明前一段已封口并接续了已确认数据。
        // 若存在这样的后续文件，当前文件中的撕裂尾部就不是可恢复的日志终态，
        // 必须按损坏处理。
        std::vector<size_t> later_nonempty_wal_count(wal_inputs.size() + 1, 0);
        for (size_t i = 0; i < wal_inputs.size(); ++i) {
            std::unique_ptr<RandomAccessFile> probe;
            const Status probe_status =
                FileSystem::Default()->NewRandomAccessFile(wal_inputs[i].path, &probe);
            if (probe_status.IsNotFound()) continue; // 新库上的合成空 wal.log。
            if (!probe_status.ok())
                throw std::runtime_error("probe WAL size " + wal_inputs[i].path +
                    ": " + probe_status.ToString());
            const uint64_t wal_size = probe->Size();
            impl_->stats_.recovery_wal_bytes += wal_size;
            if (wal_size != 0) later_nonempty_wal_count[i] = 1;
        }
        for (size_t i = wal_inputs.size(); i > 0; --i)
            later_nonempty_wal_count[i - 1] += later_nonempty_wal_count[i];
        impl_->stats_.recovery_wal_files = wal_inputs.size();
        impl_->stats_.recovery_wal_scan_ns = ElapsedNanos(wal_scan_started);

        // 恢复第二步——WAL 重放：所有未固化记录进同一个新建 memtable
        //（恢复期单线程，无并发写）。recovered_sequence 单调推进，
        // 既是重放游标也是跨代际的乱序/重复检测基准。
        impl_->mutable_mem_ = std::make_shared<MemTable>(impl_->opt_.memtable_type,
            MemTable::ComputeOptimalShards(impl_->opt_));
        uint64_t recovered_sequence = manifest_sequence;
        uint64_t replay_minimum_log = wal_inputs.empty() ? minimum_log :
            wal_inputs.front().generation;
        // 循环意图: 按代际从旧到新逐个打开 WAL 并重放；终止于清单耗尽。
        // 恢复策略由 impl_->opt_.wal_recovery_mode 决定（默认 tolerate=既有行为）。
        // kPointInTime: 某代际因损坏提前停止时，记录停点代际，循环结束后
        // 丢弃并删除所有更晚代际（一致点之后的数据不可信），实现时间点恢复。
        bool pit_stopped = false;
        uint64_t pit_stopped_generation = 0;
        uint32_t pit_stopped_segment = 0;
        size_t pit_replayed_count = 0;
        const auto wal_replay_started = std::chrono::steady_clock::now();
        for (size_t wi = 0; wi < wal_inputs.size(); ++wi) {
            const auto& input = wal_inputs[wi];
            if (recovered_sequence > kMaxAssignableSequenceNumber)
                throw std::runtime_error("sequence number space exhausted");
            // B.6: 只读时用只读构造（不开追加句柄，零文件改动）；
            // Recover 同样透传 impl_->read_only_，尾部残留只忽略不截断。
            WAL recovery(input.path, impl_->opt_.sync_wal, recovered_sequence + 1,
                false, WAL::Tuning{}, impl_->read_only_);
            if (!recovery.OpenStatus().ok())
                throw std::runtime_error("open WAL " + input.path + ": " +
                    recovery.OpenStatus().ToString());
            std::vector<WAL::Record> records;
            bool stopped_early = false;
            WalRecoveryMode recovery_mode = impl_->opt_.wal_recovery_mode;
            if (recovery_mode == WalRecoveryMode::kTolerateCorruptedTail &&
                later_nonempty_wal_count[wi + 1] != 0) {
                // 撕裂尾部只能出现在非空 WAL 流的末尾。较早的段在任何后续数据
                // 追加之前就已封口；截断它并回放后续段会静默跳过已确认的记录。
                recovery_mode = WalRecoveryMode::kAbsoluteConsistency;
            }
            uint64_t durable_size = 0;
            uint64_t durable_last_sequence = 0;
            if (wal_tracking_enabled) {
                const auto tracked = tracked_wal_generations.find(input.generation);
                if (tracked != tracked_wal_generations.end() && !tracked->second.obsolete) {
                    const auto boundary = tracked->second.durable_segments.find(input.segment);
                    if (boundary != tracked->second.durable_segments.end() &&
                        boundary->second.has_durable_boundary) {
                        durable_size = boundary->second.durable_size;
                        durable_last_sequence = boundary->second.last_sequence;
                    }
                }
            }
            st = recovery.Recover(recovered_sequence, &records,
                recovery_mode, &stopped_early, impl_->read_only_,
                durable_size, durable_last_sequence);
            if (!st.ok()) throw std::runtime_error("WAL recover: " + st.ToString());
            impl_->stats_.recovery_wal_records_scanned += records.size();
            // 循环意图: 逐条重放本代 WAL 记录。
            for (const auto& record : records) {
                // 关键（幂等性）: sequence <= manifest_sequence 的记录已随
                // flush 固化进 SST，跳过即可——重复重放不会重复插入。
                if (record.sequence <= manifest_sequence) continue;
                // 跨代际必须严格递增；否则说明 WAL 被拼接/损坏，拒绝打开。
                // WAL 写入分配的是连续全局序列区间。已落入 MANIFEST/SST 的旧记录
                // 可以跳过，但从 replay floor 之后开始，每条未固化记录必须恰好
                // 接续前一条；仅检查单调递增会把缺失的 WAL record 当成合法空洞，
                // 从而静默隐藏已确认写入。
                if (recovered_sequence >= kMaxAssignableSequenceNumber ||
                    record.sequence != recovered_sequence + 1)
                    throw std::runtime_error(
                        "WAL sequence gap, duplicate, or unordered sequence detected during recovery");
                // 委托写原语应用记录（唯一实现数据区 + meta 区联动）。
                detail::ApplyWrite(impl_->mutable_mem_.get(), record.type,
                    record.key, record.value, record.sequence);
                ++impl_->stats_.recovery_wal_records_applied;
                recovered_sequence = record.sequence;
            }
            // 仅 kPointInTime 把"提前停止"当作停点；tolerate 的尾部截断
            // 是正常恢复动作，不影响后续代际的重放。
            if (stopped_early && impl_->opt_.wal_recovery_mode == WalRecoveryMode::kPointInTime) {
                pit_stopped = true;
                pit_stopped_generation = input.generation;
                pit_stopped_segment = input.segment;
                pit_replayed_count = wi + 1;
                std::fprintf(stderr,
                    "[lsm] WAL point-in-time recovery stopped at generation %llu, "
                    "sequence %llu; discarding later generations\n",
                    static_cast<unsigned long long>(input.generation),
                    static_cast<unsigned long long>(recovered_sequence));
                break;
            }
        }
        // 对 MANIFEST tracking 的 WAL，只有在后续每个已发布段都为空时，
        // 时间点恢复才可以截断未确认的尾部。非空的后续段需要事务性回滚高水位，
        // 因此 fail-closed，而不是删除 MANIFEST 仍声明的文件。
        if (pit_stopped && wal_tracking_enabled &&
            later_nonempty_wal_count[pit_replayed_count] != 0)
            throw std::runtime_error(
                "point-in-time recovery stopped before later nonempty MANIFEST-tracked WAL data");

        // kPointInTime 停点善后：legacy WAL 可删除更晚代际；tracked WAL 保留
        // MANIFEST 已发布的空后缀，避免未经事务提交就降低高水位。
        // 保证下次打开不会重放一致点之后的不可信数据。删除失败则拒绝打开
        //（宁可报错，不能留下"半恢复"状态）。此为该模式的显式语义，非默认行为。
        if (pit_stopped && !wal_tracking_enabled) {
            // legacy WAL 没有需要保留的 MANIFEST 高水位。保持历史时间点行为：
            // 可写打开删除不可信后缀，只读实例则将其隐藏。
            if (!impl_->read_only_) {
                for (size_t wi = pit_replayed_count; wi < wal_inputs.size(); ++wi) {
                    Status del = FileSystem::Default()->DeleteFile(wal_inputs[wi].path);
                    if (!del.ok() && !del.IsNotFound())
                        throw std::runtime_error("remove WAL beyond point-in-time: " + del.ToString());
                }
            }
            wal_generations.erase(std::remove_if(wal_generations.begin(), wal_generations.end(),
                [pit_stopped_generation, pit_stopped_segment](const WalRef& entry) {
                    if (entry.generation > pit_stopped_generation) return true;
                    return entry.generation == pit_stopped_generation &&
                        entry.segment > pit_stopped_segment;
                }), wal_generations.end());
        }

        impl_->stats_.recovery_wal_replay_ns = ElapsedNanos(wal_replay_started);

        // 打开活动 WAL 供后续写入：有代际文件则续写最新一代（追加模式），
        // 否则用旧版 wal.log。起始序列号 = recovered_sequence + 1，与重放无缝衔接。
        // 关键: Tuning 第三参数 write_buffer_bytes（P1-1 用户态写缓冲）必须
        // 传递——历史上轮转/重开路径漏传导致缓冲失效，已修复；三处 WAL 构造
        // （此处两分支 + RotateMemtable）必须保持一致。sync_wal=true 时缓冲
        // 置 0：每批都要 fsync，缓冲无意义且徒增复杂度。
        auto latest_tracked_generation = [&]() {
            auto active = tracked_wal_generations.end();
            for (auto it = tracked_wal_generations.begin();
                it != tracked_wal_generations.end(); ++it) {
                if (!it->second.obsolete) active = it;
            }
            return active;
        };
        if (impl_->read_only_) {
            // B.6: 只读打开不创建/续写活动 WAL；只记录当前活动代际供观测。
            if (wal_tracking_enabled) {
                const auto active = latest_tracked_generation();
                if (active == tracked_wal_generations.end())
                    throw std::runtime_error("MANIFEST tracking has no active WAL generation");
                impl_->current_wal_number_ = active->first;
            }
            else {
                impl_->current_wal_number_ =
                    wal_generations.empty() ? 0 : wal_generations.back().generation;
            }
        }
        else if (wal_tracking_enabled) {
            const auto active = latest_tracked_generation();
            if (active == tracked_wal_generations.end())
                throw std::runtime_error("MANIFEST tracking has no active WAL generation");
            const auto active_file = std::find_if(wal_generations.begin(),
                wal_generations.end(), [&](const WalRef& entry) {
                    return entry.generation == active->first &&
                        entry.segment == active->second.highest_segment;
                });
            if (active_file == wal_generations.end())
                throw std::runtime_error("MANIFEST active WAL segment is missing");
            impl_->current_wal_number_ = active->first;
            impl_->wal_ = std::make_unique<WAL>(impl_->opt_.db_path + "/" +
                active_file->name, impl_->opt_.sync_wal, recovered_sequence + 1,
                impl_->opt_.collect_write_path_stats, MakeWalTuning(impl_->opt_),
                false, impl_->MakeWalMetadataCallbacks(active->first));
            if (!impl_->wal_->OpenStatus().ok())
                throw std::runtime_error("open tracked WAL: " + impl_->wal_->OpenStatus().ToString());
            impl_->wal_->SetNextSequence(recovered_sequence + 1);
        }
        else {
            // legacy WAL 已在上方回放并保留。新的 tracked 代际只有在其空的
            // segment 0 与目录项都持久化之后才提交；后续的 segment/Sync 元数据
            // 走回调。
            const uint64_t legacy_max_generation = wal_generations.empty()
                ? 0 : wal_generations.back().generation;
            const bool fresh_database = wal_inputs.empty() &&
                manifest_sequence == 0 && minimum_log == 0 &&
                !legacy_wal_exists && wal_generations.empty();
            // WAL-D2 fail-closed 闸门：含数据的 legacy 库不允许普通 Open 隐式
            // 升级 tracking（那会改变恢复语义并新建 WAL 代际）。必须显式调用
            // DB::MigrateLegacyWalTracking（或只读打开抢救数据）。全新空库
            // （fresh_database）首次启用 tracking 不算 legacy 迁移，不受限。
            // 闸门位于重放之后：数据本身的损坏/序列错误仍优先按原语义报出。
            if (!fresh_database && !impl_->opt_.migrate_legacy_wal_tracking)
                throw std::runtime_error(
                    "legacy WAL database requires explicit migration: call "
                    "DB::MigrateLegacyWalTracking (ordinary Open refuses to change "
                    "recovery semantics)");
            uint64_t new_generation = 0;
            {
                std::lock_guard number_lock(impl_->file_number_mu_);
                st = impl_->versions_.NewFileNumber(&new_generation);
            }
            if (!st.ok())
                throw std::runtime_error("allocate tracked WAL generation: " + st.ToString());
            st = impl_->CreateTrackedWalGeneration(new_generation,
                recovered_sequence + 1, legacy_max_generation,
                fresh_database, &impl_->wal_);
            if (!st.ok())
                throw std::runtime_error("create tracked WAL generation: " + st.ToString());
            impl_->current_wal_number_ = new_generation;
            if (fresh_database) replay_minimum_log = new_generation;
            impl_->wal_->SetNextSequence(recovered_sequence + 1);
        }
        impl_->mutable_log_number_ = replay_minimum_log;
        impl_->seq_.store(recovered_sequence, std::memory_order_relaxed);
        // C0.1: 恢复出的全部序列号视为已连续完成（重放是单线程串行插入），
        // 水位直接置到恢复终点；此后并发写入经 CompleteSequenceRange 推进。
        impl_->completed_seq_.store(recovered_sequence, std::memory_order_relaxed);
        impl_->next_expected_ = recovered_sequence + 1;

        // 发布首个读视图：恢复出的 memtable + MANIFEST 重建的 Version。
        // 构造期没有旧视图可回退；发布失败必须中止打开。
        if (!PublishSuperVersionLocked())
            throw std::runtime_error("cannot install initial SuperVersion");

        // 后台流水线：flush 池与 compaction 池分离（默认各 1 线程），
        // impl_->bg_ 是周期巡检线程（兜底调度 + 回收旧视图 + 调 bloom）。
        // B.6: 只读实例不启动任何后台线程（无 flush/compaction/巡检可做，
        // 也不允许它们写文件）；impl_->scheduler_ 保持 nullptr，GetStats 已判空。
        if (!impl_->read_only_) {
            impl_->scheduler_ = std::make_unique<BackgroundScheduler>(
                impl_->opt_.flush_threads, impl_->opt_.compaction_threads,
                impl_->opt_.collect_write_path_stats);
            // 此处任何失败都经 CtorLockGuard 回滚，它按正确顺序释放 OS 锁
            // 与进程内预占。
            impl_->bg_ = std::jthread([this] { BackgroundLoop(); });
        }
        // 构造成功：解除栈上守卫，锁所有权交还 impl_->lock_handle_ 成员，由 ~DB 释放。
        // 此后不再有任何抛异常路径，守卫即便保留也无副作用，dismiss 仅为语义清晰。
        impl_->stats_.recovery_total_ns = ElapsedNanos(recovery_total_started);
        impl_->stats_.recovery_metrics_available = true;
        ctor_lock_guard.dismissed = true;
    }

    // 功能: 关闭数据库：注销同进程登记 → 置 shutdown 唤醒所有等待者 →
    //       join 后台线程 → 关线程池 → 最终 flush + compact → RAII 释放目录锁。
    // 原理: 最终 flush 把 memtable 残留数据固化成 SST，最终 compact 整理层级，
    //       使下次打开重放量最小；失败只打日志不抛（析构必须 noexcept 语义）。
    // 线程安全: 调用方须保证无并发前台读写；impl_->shutdown_ 用 release 发布，
    //       各等待路径以 acquire 读取后退出。
    // 注意: 目录锁用栈上 RAII 释放，覆盖下面多条提前 return 路径。
    DB::~DB() {
        // 保持进程内预占，直到收尾与 OS 解锁都完成。在析构入口就释放它，
        // 会让同进程的第二个 DB 与仍在运行的 flush/compaction 收尾竞争。
        impl_->shutdown_.store(true, std::memory_order_release);
        impl_->background_cv_.notify_all();
        impl_->memtable_cv_.notify_all();
        // WR-D1：等待自己写入的隐式读者必须观察到 shutdown 并 fail-closed
        // 退出，而不是在析构中挂起。
        {
            std::lock_guard lk(impl_->watermark_mu_);
            impl_->ryw_cv_.notify_all();
        }

        struct LockRelease {
            void** handle;
            bool* registered;
            const std::string* key;
            ~LockRelease() noexcept {
                if (handle && *handle) {
                    void* owned = *handle;
                    *handle = nullptr;
                    try {
                        Status st = FileSystem::Default()->UnlockFile(owned);
                        if (!st.ok()) {
                            const std::string message = st.ToString();
                            std::fprintf(stderr, "[DB::~DB] unlock failed: %s\n",
                                message.c_str());
                        }
                    }
                    catch (...) {
                        std::fprintf(stderr, "[DB::~DB] unlock raised an exception\n");
                    }
                }
                // 先解锁；进程内预占可防止同进程的另一打开者在 fcntl 解锁窗口
                // 期间进入。
                if (registered && *registered && key) {
                    try {
                        std::lock_guard lk(g_open_dirs_mu);
                        auto it = g_open_dirs.find(*key);
                        if (it != g_open_dirs.end()) g_open_dirs.erase(it);
                        *registered = false;
                    }
                    catch (...) {
                        std::fprintf(stderr,
                            "[DB::~DB] open-directory registry cleanup failed\n");
                    }
                }
            }
        } lock_release{
            &impl_->lock_handle_, &impl_->lock_registered_, &impl_->lock_key_ };

        // ★ 析构必须 noexcept：任何异常都吞掉，绝不让 std::terminate 触发
        try {
            if (impl_->bg_.joinable()) impl_->bg_.join();
            if (impl_->scheduler_) impl_->scheduler_->Shutdown();

            // B.6: 只读实例零后台线程、零文件写入——直接收尾（无 final flush/
            // compact 可做；impl_->lock_handle_ 为 nullptr，LockRelease 自然无操作）。
            if (impl_->read_only_) return;

            // 如果 db_path 已被外部删除（例如 benchmark / 测试在 db 析构前
            // remove_all），跳过 final flush/compact。否则 Flush() →
            // RotateMemtable() 会尝试在已删除的目录里创建新 WAL，
            // 产生 "[lsm] failed to remove unopened WAL" 和
            // "[DB::~DB] final flush failed" 的 IOError 噪声。
            // 这不是正确性问题（数据已无法持久化），但会误导观察者。
            if (FileSystem::Default()->FileExists(impl_->opt_.db_path).IsNotFound()) {
                std::fprintf(stderr,
                    "[DB::~DB] db_path missing; skipping final flush/compact\n");
                return;
            }

            // 部分应用于 MemTable 的 WAL 批次必须留在活动 WAL 中；否则收尾的
            // Flush/Compaction 只固化其 memtable 前缀，并可能删掉完整的恢复记录。
            if (impl_->memtable_apply_failed_.load(std::memory_order_acquire)) {
                std::fprintf(stderr,
                    "[DB::~DB] write path recovery required; preserving active WAL for recovery\n");
                return;
            }
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire)) {
                std::fprintf(stderr,
                    "[DB::~DB] SuperVersion publication failed; skipping final flush/compaction\n");
                return;
            }
            // WR-D6：本实例的后台维护已经失败；收尾 flush 很可能同样失败并
            // 增加噪声。每条已确认写入仍在 WAL 中；重开可恢复。
            if (impl_->bg_error_.load(std::memory_order_acquire)) {
                std::fprintf(stderr,
                    "[DB::~DB] background maintenance failed; preserving WAL for recovery\n");
                return;
            }
            // 错误分支: MANIFEST 提交状态不确定（此前 LogAndApply 半途失败）
            // 时不能再写元数据，直接跳过收尾，留给重开时恢复流程裁决。
            if (impl_->versions_.CommitStateUncertain()) return;
            Status flush_status = Flush();
            if (!flush_status.ok()) {
                std::fprintf(stderr, "[DB::~DB] final flush failed: %s\n",
                    flush_status.ToString().c_str());
                return;
            }
            TimedCompactionLock lk(impl_->compaction_mu_,
                impl_->stats_.compaction_lock_hold_ns,
                impl_->stats_.compaction_mutex_wait_ns,
                impl_->stats_.compaction_mutex_wait_latency,
                impl_->stats_.compaction_mutex_hold_latency,
                impl_->opt_.collect_write_path_stats);
            Status compact_status = CompactLocked(&lk);
            if (!compact_status.ok())
                std::fprintf(stderr, "[DB::~DB] final compaction failed: %s\n",
                    compact_status.ToString().c_str());
        }
        catch (const std::exception& e) {
            std::fprintf(stderr, "[DB::~DB] suppressed exception: %s\n", e.what());
        }
        catch (...) {
            std::fprintf(stderr, "[DB::~DB] suppressed unknown exception\n");
        }
    }

    // ============================================================================
    // SuperVersion 发布
    // ============================================================================

    // 功能: 把当前 mutable memtable + immutable 队列 + Version 组合成新的
    //       SuperVersion 并 Install 为当前读视图。
    // 原理: 读视图是三个 shared_ptr 的快照组合；Install 后旧视图进延迟释放
    //       队列，仍被读者引用的对象等 PurgeObsolete 时回收——写者换视图
    //       不阻塞读者，这是无锁读吞吐的基础。
    // 线程安全: 必须持 impl_->memtable_mu_（函数名 Locked 即此约定）；Install 内部
    //       另有 VersionManager 自己的短临界区。
    // 注意: 每次轮转/flush 弹出/compaction 安装后都要调用，否则读者停留在
    //       旧视图上看不到新数据布局。同时发布 impl_->l0_file_count_，写路径背压
    //       只读这个原子，不在每个 Put 上调用 VersionSet::Current()。
    bool DB::PublishSuperVersionLocked() {
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return false;
        try {
            std::vector<std::shared_ptr<MemTable>> immutable_mems;
            immutable_mems.reserve(impl_->immutable_mems_.size());
            for (const auto& immutable : impl_->immutable_mems_)
                immutable_mems.push_back(immutable.memtable);
            InstallSuperVersionLocked(impl_->mutable_mem_, immutable_mems);
            return true;
        }
        catch (const std::exception& e) {
            // 候选视图构造与 RCU 退役预约都在 exchange 之前完成。
            // 因此抛异常时旧视图保持不变。
            impl_->superversion_publish_failed_.store(true, std::memory_order_release);
            impl_->memtable_cv_.notify_all();
            impl_->background_cv_.notify_all();
            {
                std::lock_guard lk(impl_->watermark_mu_);
                impl_->ryw_cv_.notify_all();
            }
            std::fprintf(stderr,
                "[lsm] SuperVersion publication failed; preserving old read view, "
                "reopen required: %s\n", e.what());
            return false;
        }
        catch (...) {
            impl_->superversion_publish_failed_.store(true, std::memory_order_release);
            impl_->memtable_cv_.notify_all();
            impl_->background_cv_.notify_all();
            {
                std::lock_guard lk(impl_->watermark_mu_);
                impl_->ryw_cv_.notify_all();
            }
            std::fprintf(stderr,
                "[lsm] SuperVersion publication failed; preserving old read view, "
                "reopen required\n");
            return false;
        }
    }

    void DB::InstallSuperVersionLocked(
        const std::shared_ptr<MemTable>& mutable_mem,
        const std::vector<std::shared_ptr<MemTable>>& immutable_mems) {
        // 保持所有权直到 Install 完成。构造视图或预约 RCU 退役槽都可能抛异常；
        // 两种失败都不得泄漏候选 SuperVersion。
        auto sv_owner = std::make_unique<SuperVersion>();
        auto* sv = sv_owner.get();
        sv->mutable_mem = mutable_mem;
        sv->immutable_mems = immutable_mems;
        sv->version = impl_->versions_.Current();
        size_t l0_files = 0;
        size_t rt_count = 0, mo_count = 0;
        if (sv->version) {
            if (!sv->version->levels.empty())
                l0_files = sv->version->levels[0].size();
            // 按实际载荷类型统计每个 meta 源。把每个仅含 meta 的 SST 同时当作
            // 两种类型，会迫使仅 Merge 的数据库在每次点查时扫描所有 meta 块的
            // range tombstone（反之亦然）。
            for (const auto& level : sv->version->levels) {
                for (const auto& f : level) {
                    if (!f.has_meta || !f.reader) continue;
                    if (f.reader->HasRangeTombstones()) ++rt_count;
                    if (f.reader->HasMergeOperands()) ++mo_count;
                }
            }
        }
        if (sv->mutable_mem) {
            if (sv->mutable_mem->HasRangeTombstones()) ++rt_count;
            if (sv->mutable_mem->HasMergeOperands()) ++mo_count;
        }
        for (const auto& imm : sv->immutable_mems) {
            if (!imm) continue;
            if (imm->HasRangeTombstones()) ++rt_count;
            if (imm->HasMergeOperands()) ++mo_count;
        }
        sv->meta_range_tombstone_count.store(rt_count,
            std::memory_order_release);
        sv->meta_merge_operand_count.store(mo_count,
            std::memory_order_release);
        impl_->version_mgr_.Install(sv);
        sv_owner.release();
        impl_->l0_file_count_.store(l0_files, std::memory_order_release);
    }

    // ============================================================================
    // 写路径
    // ============================================================================

    // 功能: 写入一条 key→value。P1-7：包装成单条 WriteBatch 走统一写入主体。
    // 线程安全: 可多线程并发；背压/WAL 组提交/轮转均在 WriteInternal 内处理。
    // 旧签名委托 WriteOptions{}：持久化口径完全由全局 sync_wal 决定（行为不变）。
    Status DB::Put(const std::string& key, const std::string& value) {
        return Put(key, value, WriteOptions{});
    }

    // B.2 按批 sync 重载：只把「显式按批要求」wo.sync 传给 WAL；全局
    // sync_wal 由 WAL 构造时的 sync_ 承载，落盘判定在 WAL 内完成——
    // 非预算：sync_ || batch_sync 逐批 fsync（OR 语义不变）；
    // 预算：仅 wo.sync=true 的批返回前 fsync，全局默认走后台刷盘。
    // 若在此处 OR 进全局口径，预算模式将无法区分显式要求与默认口径。
    Status DB::Put(const std::string& key, const std::string& value, const WriteOptions& wo) {
        try {
            return WriteOne(RecordType::kValue, key, value, wo.sync);
        }
        catch (...) { return Status(Code::kIOError); }
    }

    // 功能: 删除一个 key（写入 kDeletion 墓碑，读路径遇墓碑返回 NotFound；
    //       真正回收空间发生在 compaction）。同样走 WriteInternal。
    Status DB::Delete(const std::string& key) {
        return Delete(key, WriteOptions{});
    }

    // B.2 按批 sync 重载（语义同 Put 重载：只传显式要求 wo.sync）。
    Status DB::Delete(const std::string& key, const WriteOptions& wo) {
        try {
            const std::string empty;
            return WriteOne(RecordType::kDeletion, key, empty, wo.sync);
        }
        catch (...) { return Status(Code::kIOError); }
    }

    // Range Delete: 删除 [begin_key, end_key) 区间内所有 key。
    // 实现: WAL 中以 kRangeDeletion 类型编码（key=begin_key, value=end_key）。
    //   存入 memtable meta 区域，随 flush 持久化到 SST meta block。
    //   不进入 memtable/SST 的 internal key 序列，排序语义不受影响。
    // 旧签名不附带显式 sync，与 Put 的两参版本一样只跟随全局 sync_wal。
    Status DB::DeleteRange(const std::string& begin_key, const std::string& end_key) {
        return DeleteRange(begin_key, end_key, WriteOptions{});
    }

    Status DB::DeleteRange(const std::string& begin_key, const std::string& end_key,
        const WriteOptions& wo) {
        if (begin_key >= end_key)
            return Status::InvalidArgument("DeleteRange: begin >= end");
        try {
            return WriteOne(RecordType::kRangeDeletion, begin_key, end_key, wo.sync);
        }
        catch (...) { return Status(Code::kIOError); }
    }

    // Merge: 对 key 追加一个 merge operand。
    // WAL 编码: kMerge 类型（key=用户键, value=operand）。
    // 存入 memtable meta 区域，随 flush 持久化到 SST meta block。
    // 旧签名不附带显式 sync。wo.sync 只表示本批显式要求，不把全局 sync_wal
    // 折进这个布尔值（预算刷盘要能区分二者）。
    Status DB::Merge(const std::string& key, const std::string& value) {
        return Merge(key, value, WriteOptions{});
    }

    Status DB::Merge(const std::string& key, const std::string& value, const WriteOptions& wo) {
        if (!impl_->merge_op_)
            return Status::InvalidArgument("Merge: no merge operator set");
        try {
            return WriteOne(RecordType::kMerge, key, value, wo.sync);
        }
        catch (...) { return Status(Code::kIOError); }
    }

    void DB::SetMergeOperator(std::shared_ptr<MergeOperator> op) {
        impl_->merge_op_ = std::move(op);
    }

    // 功能: P1-8 批量提交入口：整批一次 WAL 组提交，批内序列号连续，
    //       背压按整批判定一次；批要么全部可见要么全部不可见（原子性）。
    Status DB::Write(const WriteBatch& batch) {
        return Write(batch, WriteOptions{});
    }

    // B.2 按批 sync 重载：只传显式要求 wo.sync（全局口径由 WAL sync_ 承载）；
    // 组提交合并批内取最高要求（任一显式要求 sync 即整批 fsync，只多不少）。
    Status DB::Write(const WriteBatch& batch, const WriteOptions& wo) {
        return WriteInternal(batch.entries, wo.sync);
    }

    // ============================================================================
    // 写入主体：单条与批量共用一条路径。
    //
    // 原来 Put / Delete 是两份近 90 行的重复代码，唯一差别是 ValueType 和
    // 是否带 value；合并后只有一处需要维护背压、序列号推进和轮转判定。
    // ============================================================================
    // 功能: 单条与批量共用的写入主体。固定顺序：
    //       ① WaitForWriteCapacity 背压 → ② 取 impl_->write_mu_ 共享锁并复核容量
    //       → ③ WAL 追加（先日志）→ ④ memtable 插入（后数据）→ ⑤ 轮转判断。
    // 原理: WAL 先行保证崩溃恢复不丢已确认写入；impl_->write_mu_ 用 shared_mutex：
    //       写者之间取共享端可并发（WAL 内部组提交、SkipList 分片自带锁），
    //       只有轮转的指针替换段取独占端，把互斥开销压到最小。
    //       先插 memtable 再判轮转，保证触发轮转的那批数据已在旧表中。
    // 参数: entries 待写条目（key/value/type）；空批直接返回 OK。
    //       sync 本批「显式」持久化要求（wo.sync）；全局 sync_wal 由 WAL
    //       构造时的 sync_ 承载，二者在 WAL 内合成落盘判定（预算模式只
    //       放宽全局默认，不削弱显式要求）。组提交合并批内取最高要求（B.2）。
    // 返回: OK 或背压/IO 错误；WAL 失败时号段由 CompleteSequenceRange
    //       记为已消耗，避免序列号复用与水位停滞。
    // 线程安全: 可并发；持 impl_->write_mu_ 共享端期间 memtable 指针不会切换。
    // 注意: 外层 while(true) 是背压重试循环——拿到共享锁后发现容量又满
    //       （其它写者抢先填满），放锁回到 ① 重新等待；正常路径一次即返回。
    namespace {
        struct OneWrite { RecordType type; const std::string& key; const std::string& value; };
        struct OneBatch {
            OneWrite entry;
            size_t size() const noexcept { return 1; }
            bool empty() const noexcept { return false; }
            const OneWrite& operator[](size_t) const noexcept { return entry; }
            const OneWrite* begin() const noexcept { return &entry; }
            const OneWrite* end() const noexcept { return &entry + 1; }
        };
        Status AppendWalEntries(WAL* wal, const std::vector<WriteBatch::Entry>& entries,
            uint64_t* sequence, bool sync) {
            if (entries.size() == 1)
                return wal->Append(entries[0].key, entries[0].value, entries[0].type, sequence, sync);
            return wal->AppendBatch(entries, sequence, sync);
        }
        template <class Batch>
        Status AppendWalEntries(WAL* wal, const Batch& entries, uint64_t* sequence, bool sync) {
            return wal->Append(entries[0].key, entries[0].value, entries[0].type, sequence, sync);
        }
        struct RywCacheSlot { const void* impl = nullptr; uint64_t epoch = 0; std::atomic<uint64_t>* bound = nullptr; };
        RywCacheSlot* RywCache() { static thread_local RywCacheSlot cache[4]{}; return cache; }
    }

    template <class Batch>
    Status DB::WriteInternalT(const Batch& entries, bool sync) {
        // 纯观测计时，不参与写入、持久化或调度决策。
        ScopedLatencyTimer write_latency_timer(impl_->stats_.write_latency,
            impl_->opt_.collect_write_path_stats);
        // 只跟踪这个区间：WAL 可能已提交，而对应的 MemTable 应用/完成发布
        // 尚未结束。该窗口内的意外异常必须冻结 DB，并让连续读水位停留在
        // 该批之前。
        uint64_t wal_range_pending_apply = 0;
        bool batch_completed = false;
        // B.6: 只读实例拒绝一切写入（Put/Delete/Write 全重载在此统一拦截），
        // 放在空批短路之前——只读语义优先于"空批 OK"的常规捷径。
        if (impl_->read_only_) return Status::IOError("database is read-only");
        if (impl_->memtable_apply_failed_.load(std::memory_order_acquire) ||
            impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status(Code::kIOError);
        // WR-D6：粘滞的后台维护失败拒绝新写入；已确认数据留在 WAL 中，
        // 重开即可恢复实例。
        if (impl_->bg_error_.load(std::memory_order_acquire))
            return Status::IOError("background maintenance failed; reopen for recovery");
        if (entries.empty()) return Status::OK();
        // 背压重试循环: 每轮先等容量再抢共享锁复核；终止于写入成功或出错。
        try {
        while (true) {
            if (impl_->opt_.collect_write_path_stats)
                impl_->stats_.write_loop_attempts.fetch_add(1, std::memory_order_relaxed);
            Status capacity_status;
            {
                ScopedDurationRecorder capacity_timer(impl_->stats_.capacity_wait,
                    impl_->opt_.collect_write_path_stats);
                capacity_status = WaitForWriteCapacity();
            }
            if (!capacity_status.ok()) return capacity_status;

            // 关键: 写者只取共享端；此锁覆盖 WAL 追加 + memtable 插入 + 轮转判断，
            // 直到函数返回（或轮转前主动 unlock）。轮转指针替换取独占端时，
            // 所有在途写者都已完成，保证 Add 与 shared_ptr 赋值不竞争。
            std::shared_lock write_lk(impl_->write_mu_, std::defer_lock);
            // 只统计获取 write_mu_ 的等待；checkpoint gate 的等待发生在解锁之后，
            // 属于独立准入等待，不混入锁等待阶段。
            {
                ScopedDurationRecorder write_lock_timer(impl_->stats_.write_lock_wait,
                    impl_->opt_.collect_write_path_stats);
                write_lk.lock();
            }
            ScopedDurationRecorder write_lock_hold_timer(impl_->stats_.write_lock_hold,
                impl_->opt_.collect_write_path_stats);
            // CreateCheckpoint 使用独占 write_mu_ 获取，在发布 checkpoint_active_
            // 之前排空所有更早的写者。之后到达的写者在等待前先放弃共享锁，
            // 因此不会阻塞检查点的 Flush/轮转。
            if (impl_->checkpoint_active_.load(std::memory_order_acquire)) {
                if (impl_->opt_.collect_write_path_stats)
                    impl_->stats_.write_checkpoint_retries.fetch_add(1, std::memory_order_relaxed);
                write_lock_hold_timer.Stop();
                write_lk.unlock();
                std::unique_lock gate_lock(impl_->checkpoint_gate_mu_);
                {
                    ScopedDurationRecorder gate_timer(impl_->stats_.checkpoint_gate_wait,
                        impl_->opt_.collect_write_path_stats);
                    impl_->checkpoint_gate_cv_.wait(gate_lock, [&] {
                        return !impl_->checkpoint_active_.load(std::memory_order_acquire);
                    });
                }
                continue;
            }
            if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
                return Status::IOError("WAL/MemTable write path failed; reopen for recovery");
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            // WR-D6：在写锁内重新检查；后台工作者可能在容量等待与准入之间
            // 冻结了维护。
            if (impl_->bg_error_.load(std::memory_order_acquire))
                return Status::IOError("background maintenance failed; reopen for recovery");
            // 拿到锁后复核 stop 阈值（默认 4）：WaitForWriteCapacity 到这里
            // 之间队列可能又被别的写者填满。
            bool capacity_available;
            if (impl_->opt_.lock_free_backpressure) {
                // P1-5 快路径: 只读 impl_->immutable_count_ 原子镜像（acquire 与
                // 队列增删处的 release 配对），不抢 impl_->memtable_mu_ 全局锁。
                capacity_available = impl_->immutable_count_.load(std::memory_order_acquire)
                    < impl_->opt_.immutable_stop_threshold;
            }
            else {
                // 慢路径（默认）: 加锁读真实队列长度，语义与快路径一致。
                std::unique_lock lk(impl_->memtable_mu_, std::defer_lock);
                {
                    ScopedDurationRecorder recheck_timer(impl_->stats_.capacity_recheck_lock_wait,
                        impl_->opt_.collect_write_path_stats);
                    lk.lock();
                }
                capacity_available = impl_->immutable_mems_.size() < impl_->opt_.immutable_stop_threshold;
            }
            if (!capacity_available) {
                if (impl_->opt_.collect_write_path_stats)
                    impl_->stats_.write_capacity_retries.fetch_add(1, std::memory_order_relaxed);
                // 容量又满: 放掉共享锁回到循环开头重新走背压等待，
                // 避免持锁睡眠挡住轮转的独占端。
                write_lock_hold_timer.Stop();
                write_lk.unlock();
                continue;
            }

            // s: 本批在 WAL 组提交中分到的首个序列号（批内连续递增）。
            uint64_t s = 0;
            // 开关分派: 单条走 Append，多条走 AppendBatch（P1-8，整批一次
            // leader/follower 组提交）。返回即代表本批已按有效口径落盘：
            // 非预算——全局 sync_wal 或本批显式 sync 任一为真即 fsync；
            // 预算——显式 sync 批返回前 fsync，其余进入内核即返回（B.2）。
            // 注: Pipelined Write（WAL入队→memtable insert→等WAL I/O）经测试验证
            // 在 sync=false 场景收益为负——WAL I/O 已足够快（连续 leader 优化已
            // 消除主要等待），两阶段调用增加的锁开销 > memtable insert 与 I/O
            // 重叠收益。因此该接口已完全删除，写路径统一走同步组提交。
            // 在 WAL 分配序列区间之前预约一个完成区间槽。并发写者同时计入
            // 已入队区间与此后可能乱序完成的全部预约。
            std::atomic<uint64_t>* ryw_bound = nullptr;
            try {
                ScopedDurationRecorder prepare_timer(impl_->stats_.completion_prepare,
                    impl_->opt_.collect_write_path_stats);
                ryw_bound = PrepareThreadWriteBound();
                std::unique_lock watermark_lk(impl_->watermark_mu_, std::defer_lock);
                {
                    ScopedDurationRecorder prepare_lock_timer(impl_->stats_.completion_prepare_lock_wait,
                        impl_->opt_.collect_write_path_stats);
                    watermark_lk.lock();
                }
                const size_t max_size = impl_->completed_ranges_.max_size();
                if (impl_->completion_slots_inflight_ >= max_size ||
                    impl_->completed_ranges_.size() >
                        max_size - impl_->completion_slots_inflight_ - 1)
                    throw std::length_error("too many in-flight sequence completions");
                const size_t required = impl_->completed_ranges_.size() +
                    impl_->completion_slots_inflight_ + 1;
                if (impl_->completed_ranges_.capacity() < required) {
                    ScopedDurationRecorder reserve_timer(impl_->stats_.completion_prepare_reserve,
                        impl_->opt_.collect_write_path_stats);
                    impl_->completed_ranges_.reserve(required);
                    if (impl_->opt_.collect_write_path_stats) {
                        impl_->stats_.completion_range_reserves.fetch_add(1, std::memory_order_relaxed);
                        impl_->stats_.completion_range_reserved_pairs.fetch_add(required, std::memory_order_relaxed);
                    }
                }
                ++impl_->completion_slots_inflight_;
            }
            catch (...) {
                // 尚未发生 WAL 调用，也未发布完成预约。容量耗尽或 bad_alloc
                // 是可重试的序列前失败，不是毒化 DB 的理由。
                return Status(Code::kIOError);
            }
            struct CompletionSlotGuard {
                std::mutex* mutex;
                size_t* slots;
                bool active = true;
                void Cancel() noexcept {
                    if (!active) return;
                    std::lock_guard lk(*mutex);
                    --*slots;
                    active = false;
                }
                void Release() noexcept { active = false; }
                ~CompletionSlotGuard() { Cancel(); }
            } completion_slot{ &impl_->watermark_mu_,
                &impl_->completion_slots_inflight_ };

            Status st;
            try {
                {
                    ScopedDurationRecorder wal_append_timer(impl_->stats_.wal_append,
                        impl_->opt_.collect_write_path_stats);
                    st = AppendWalEntries(impl_->wal_.get(), entries, &s, sync);
                }
            }
            catch (...) {
                // WAL 在预约之后立即通过 s 报告分配的序列号。若 s 仍为 0，
                // 异常发生在序列分配之前，WAL 尾部/状态不可能处于不确定状态。
                if (s == 0) {
                    completion_slot.Cancel();
                    return Status(Code::kIOError);
                }

                // 一旦序列号已预约，外泄异常可能在 WAL 状态改变后打断编码/追加。
                // 不要再把该批应用于 MemTable；把它的区间标记为已消费（对水位而言），
                // 保留活动 WAL，并要求重开。
                impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                wal_range_pending_apply = s;
                // 一旦进入 CompleteSequenceRange，预留槽的递减就归它负责。
                // 先解除 guard，以免该递减之后的异常让析构再减一次槽。
                completion_slot.Release();
                CompleteSequenceRange(s, s + entries.size() - 1);
                wal_range_pending_apply = 0;
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                return Status(Code::kIOError);
            }
            if (!st.ok()) {
                // 错误分支: WAL 已分配号段但写盘失败——数据不会进 memtable，
                // 但号段必须记为已消耗，防止后续写入复用造成序列号冲突。
                if (s != 0) {
                    // 失败的 WAL append 仍会消费其已分配的序列区间。与上方异常
                    // 外泄路径完全一样地冻结 DB（WAL-D1）：WAL 可能带序列空洞
                    // 或撕裂尾部，因此后续写入不得在此代际被确认；重开后的恢复
                    // 决定真相。若发布该空洞本身抛异常，外层边界会冻结 DB，
                    // 而不是复用该序列号。
                    impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                    wal_range_pending_apply = s;
                    completion_slot.Release();
                    CompleteSequenceRange(s, s + entries.size() - 1);
                    wal_range_pending_apply = 0;
                }
                else {
                    completion_slot.Cancel();
                }
                return st;
            }
            // 从此刻起 WAL 已确认一个完整批次。在 MemTable 应用与完成水位发布
            // 都结束之前，发生异常都必须让此代际只能恢复。
            wal_range_pending_apply = s;

            MemTableWriteMetrics memtable_metrics;
            if (impl_->opt_.collect_write_path_stats) {
                auto& ms = impl_->stats_;
                memtable_metrics.key_encode = &ms.memtable_key_encode;
                memtable_metrics.shard_lock_wait = &ms.memtable_shard_lock_wait;
                memtable_metrics.skiplist_search = &ms.memtable_skiplist_search;
                memtable_metrics.skiplist_node_create = &ms.memtable_skiplist_node_create;
                memtable_metrics.skiplist_node_link = &ms.memtable_skiplist_node_link;
                memtable_metrics.skiplist_random_height = &ms.memtable_skiplist_random_height;
                memtable_metrics.skiplist_node_initialize = &ms.memtable_skiplist_node_initialize;
                memtable_metrics.skiplist_node_copy = &ms.memtable_skiplist_node_copy;
                memtable_metrics.skiplist_accounting = &ms.memtable_skiplist_accounting;
                memtable_metrics.arena_fast_allocate = &ms.memtable_arena_fast_allocate;
                memtable_metrics.arena_standard_block_allocate = &ms.memtable_arena_standard_block_allocate;
                memtable_metrics.arena_large_object_allocate = &ms.memtable_arena_large_object_allocate;
                memtable_metrics.flat_chunk_allocate = &ms.memtable_flat_chunk_allocate;
                memtable_metrics.arena_fast_allocations = &ms.arena_fast_allocations;
                memtable_metrics.arena_fallback_allocations = &ms.arena_fallback_allocations;
                memtable_metrics.arena_standard_blocks = &ms.arena_standard_blocks;
                memtable_metrics.arena_large_objects = &ms.arena_large_objects;
                memtable_metrics.arena_standard_block_bytes = &ms.arena_standard_block_bytes;
                memtable_metrics.arena_large_object_bytes = &ms.arena_large_object_bytes;
                memtable_metrics.arena_alignment_slack_bytes = &ms.arena_alignment_slack_bytes;
                memtable_metrics.flat_chunk_bytes = &ms.flat_chunk_bytes;
                memtable_metrics.meta_lock_wait = &ms.memtable_meta_lock_wait;
                memtable_metrics.meta_append = &ms.memtable_meta_append;
                memtable_metrics.flat_record_append = &ms.memtable_flat_record_append;
                memtable_metrics.flat_run_merge = &ms.memtable_flat_run_merge;
                memtable_metrics.flat_snapshot_publish = &ms.memtable_flat_snapshot_publish;
                memtable_metrics.flat_index_accounting = &ms.memtable_flat_index_accounting;
                memtable_metrics.global_accounting = &ms.memtable_global_accounting;
                memtable_metrics.flat_global_accounting = &ms.memtable_flat_global_accounting;
                memtable_metrics.skiplist_node_allocations = &ms.skiplist_node_allocations;
                memtable_metrics.skiplist_node_bytes = &ms.skiplist_node_bytes;
                memtable_metrics.skiplist_key_heap_fallbacks = &ms.skiplist_key_heap_fallbacks;
                memtable_metrics.skiplist_search_steps = &ms.skiplist_search_steps;
                memtable_metrics.skiplist_comparisons = &ms.skiplist_comparisons;
                memtable_metrics.meta_records = &ms.meta_records;
                memtable_metrics.flat_chunk_allocations = &ms.flat_chunk_allocations;
                memtable_metrics.flat_run_merge_records = &ms.flat_run_merge_records;
            }
            bool need_flush = false;
            size_t user_bytes = 0;
            // 批次记账是实际的 O(entries) 遍历，单独测量；不与 WAL 编码或 MemTable 应用混淆。
            {
                ScopedDurationRecorder accounting_timer(impl_->stats_.write_batch_accounting,
                    impl_->opt_.collect_write_path_stats);
                for (const auto& e : entries) user_bytes += e.key.size() + e.value.size();
            }

            // SkipList 分片自带锁，可并发 Add；AppendOnly 表必须整体串行。
            // Merge operand 保留到此 memtable 的生命周期结束。快照计数不足以
            // 作为回收判据：隐式 Get 与 MultiGet 读者会 pin 住 SuperVersion
            // 和 completed_seq，但不登记到 SnapshotRegistry。

            if (impl_->mutable_mem_->IsThreadSafeAdd()) {
                // 快路径（SkipList 分片表）: 不抢 impl_->memtable_mu_，分片内部锁
                // 已保证并发安全，实测 memtable_lock 等待恒 0。
                // 只测实际 MemTable 插入循环，不包含 WAL Append 和序列水位发布。
                {
                    ScopedDurationRecorder add_timer(impl_->stats_.memtable_add,
                        impl_->opt_.collect_write_path_stats);
                uint64_t seq = s;
                // 任一异常意味着 WAL 已包含完整批次、MemTable 可能只有前缀；
                // 冻结当前代际，禁止 Flush/轮转清理 WAL，交由重开重放。
                try {
                    for (const auto& e : entries) {
                        detail::ApplyWrite(impl_->mutable_mem_.get(), e.type,
                            e.key, e.value, seq, impl_->opt_.collect_write_path_stats
                                ? &memtable_metrics : nullptr);
                        ++seq;
                    }
                }
                catch (const std::exception& e) {
                    impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                    impl_->memtable_cv_.notify_all();
                    std::fprintf(stderr, "[lsm] MemTable apply exception; active WAL preserved: %s\n", e.what());
                    return Status(Code::kIOError);
                }
                catch (...) {
                    impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                    impl_->memtable_cv_.notify_all();
                    return Status(Code::kIOError);
                }
                }
                // 轮转阈值: 条数 >= memtable_entries 或字节 >= memtable_bytes
                //（默认 400000 条 / 64MiB）。任一命中即触发轮转。
                // C5: WAL 代际字节达 max_wal_bytes 也触发——限制崩溃重放体量。
                need_flush = impl_->mutable_mem_->Size() >= impl_->opt_.memtable_entries ||
                    impl_->mutable_mem_->Bytes() >= impl_->opt_.memtable_bytes ||
                    (impl_->opt_.max_wal_bytes > 0 && impl_->wal_ &&
                        impl_->wal_->BytesWritten() >= impl_->opt_.max_wal_bytes);
            }
            else {
                // 慢路径（AppendOnly 等非线程安全表）: 整段持 impl_->memtable_mu_
                // 串行插入，逻辑与快路径逐句对应，仅多一把锁。
                std::unique_lock lk(impl_->memtable_mu_, std::defer_lock);
                {
                    ScopedDurationRecorder memtable_lock_timer(impl_->stats_.memtable_lock_wait,
                        impl_->opt_.collect_write_path_stats);
                    lk.lock();
                }
                ScopedDurationRecorder memtable_lock_hold_timer(impl_->stats_.memtable_lock_hold,
                    impl_->opt_.collect_write_path_stats);
                // 锁等待由 memtable_lock_wait_ns 单独归因，Add 计时从拿到锁后开始。
                {
                    ScopedDurationRecorder add_timer(impl_->stats_.memtable_add,
                        impl_->opt_.collect_write_path_stats);
                uint64_t seq = s;
                // WAL 含有完整批次，而 MemTable 可能只含其前缀。
                // 冻结此代际并保留 WAL 以供重放。
                try {
                    for (const auto& e : entries) {
                        detail::ApplyWrite(impl_->mutable_mem_.get(), e.type,
                            e.key, e.value, seq, impl_->opt_.collect_write_path_stats
                                ? &memtable_metrics : nullptr);
                        ++seq;
                    }
                }
                catch (const std::exception& e) {
                    impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                    impl_->memtable_cv_.notify_all();
                    std::fprintf(stderr, "[lsm] MemTable apply exception; active WAL preserved: %s\n", e.what());
                    return Status(Code::kIOError);
                }
                catch (...) {
                    impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                    impl_->memtable_cv_.notify_all();
                    return Status(Code::kIOError);
                }
                }
                // C5: 与快路径同一口径（含 WAL 字节上限）。
                need_flush = impl_->mutable_mem_->Size() >= impl_->opt_.memtable_entries ||
                    impl_->mutable_mem_->Bytes() >= impl_->opt_.memtable_bytes ||
                    (impl_->opt_.max_wal_bytes > 0 && impl_->wal_ &&
                        impl_->wal_->BytesWritten() >= impl_->opt_.max_wal_bytes);
            }
            // 两种 MemTable 路径统一在 Add 完成、且非线程安全路径已释放
            // memtable_mu_ 后发布连续完成水位。后续严格持久化流水线在此之前
            // 可等待 MANIFEST durable boundary，绝不能在 MemTable 锁内等待 worker。
            completion_slot.Release();
            CompleteSequenceRange(s, s + entries.size() - 1);
            wal_range_pending_apply = 0;
            batch_completed = true;

            if (ryw_bound) {
                ScopedDurationRecorder ryw_timer(impl_->stats_.read_your_writes_publish,
                    impl_->opt_.collect_write_path_stats);
                const uint64_t last = s + entries.size() - 1;
                const uint64_t cur = ryw_bound->load(std::memory_order_relaxed);
                if (last > cur) ryw_bound->store(last, std::memory_order_relaxed);
            }
            {
                ScopedDurationRecorder commit_accounting_timer(impl_->stats_.write_commit_accounting,
                    impl_->opt_.collect_write_path_stats);
                impl_->stats_.user_write_bytes.fetch_add(user_bytes, std::memory_order_relaxed);
                impl_->stats_.puts.fetch_add(entries.size(), std::memory_order_relaxed);
            }

            if (need_flush) {
                // 关键: 先放掉共享锁再轮转——RotateMemtable 的指针替换段要
                // 取独占端，持共享锁去等独占会自死锁。本批数据已插入旧表，
                // 放锁不影响其可见性。
                write_lock_hold_timer.Stop();
                write_lk.unlock();
                Status rotate_status;
                {
                    ScopedDurationRecorder rotation_timer(impl_->stats_.rotation,
                        impl_->opt_.collect_write_path_stats);
                    try {
                        rotate_status = RotateMemtable();
                    }
                    catch (...) {
                        // 此写入已在 WAL 中持久化并应用到 MemTable。轮转只是维护；
                        // 资源耗尽不得把已确认的写入变成外泄的异常。
                        rotate_status = Status(Code::kIOError);
                    }
                }
                if (!rotate_status.ok())
                    std::fprintf(stderr,
                        "[lsm] automatic memtable rotation deferred; background retry required\n");
                try {
                    ScheduleFlush();
                }
                catch (...) {
                    // BackgroundLoop 也会轮询 immutable 队列。
                    // 调度的分配失败不得改变写入结果。
                    std::fprintf(stderr, "[lsm] flush scheduling deferred after write\n");
                }
            }
            return Status::OK();
        }
        }
        catch (...) {
            if (wal_range_pending_apply != 0) {
                // WAL 已确认该序列区间，但对应的 MemTable 完成未发布。
                // 冻结此代际：即使已插入前缀，其序列仍高于连续读水位；
                // 重开将重放完整的 WAL 批次。
                impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
            }
            // 批次水位一旦发布，其余操作都是可选的统计/轮转/调度。
            // 这些操作中任何一个抛异常，都不得把已确认写入报告为失败。
            return batch_completed ? Status::OK() : Status(Code::kIOError);
        }
    }

    void DB::RecordWriteOutcome(const Status& status) noexcept {
        if (status.ok()) {
            impl_->stats_.write_successes.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        impl_->stats_.write_failures.fetch_add(1, std::memory_order_relaxed);
        switch (status.code()) {
        case Code::kNotFound:
            impl_->stats_.write_error_not_found.fetch_add(1, std::memory_order_relaxed);
            break;
        case Code::kCorruption:
            impl_->stats_.write_error_corruption.fetch_add(1, std::memory_order_relaxed);
            break;
        case Code::kIOError:
            impl_->stats_.write_error_io.fetch_add(1, std::memory_order_relaxed);
            break;
        case Code::kInvalidArgument:
            impl_->stats_.write_error_invalid_argument.fetch_add(1, std::memory_order_relaxed);
            break;
        case Code::kBusy:
            impl_->stats_.write_error_busy.fetch_add(1, std::memory_order_relaxed);
            break;
        case Code::kOk:
            break;
        }
    }

    Status DB::WriteInternal(const std::vector<WriteBatch::Entry>& entries, bool sync) {
        const bool collect = impl_->opt_.collect_write_path_stats;
        if (collect) impl_->stats_.write_calls.fetch_add(1, std::memory_order_relaxed);
        Status status = WriteInternalT(entries, sync);
        if (collect) RecordWriteOutcome(status);
        return status;
    }
    Status DB::WriteOne(RecordType type, const std::string& key, const std::string& value, bool sync) {
        const bool collect = impl_->opt_.collect_write_path_stats;
        if (collect) impl_->stats_.write_calls.fetch_add(1, std::memory_order_relaxed);
        Status status = WriteInternalT(OneBatch{ { type, key, value } }, sync);
        if (collect) RecordWriteOutcome(status);
        return status;
    }

    // C0.1 功能: 登记批区间 [first, last] 完成并推进连续完成水位。
    // 原理: WAL 组提交在锁内分配互不重叠的连续号段，但各批 memtable 插入
    //       并发完成、顺序不定；impl_->seq_ 只记录最大完成号，可能跨过
    //       在途号段。所有隐式读（Get/MultiGet/Iterator）必须使用连续完成前缀，
    //       否则会让较大号段完成后暴露尚未完成的较小 WriteBatch。
    //       本函数把区间挂入集合后从 impl_->next_expected_ 起连续吸收，水位
    //       只前进不后退；失败批的号段同样登记（已消耗、无数据），
    //       既防序列号复用也防水位停滞。
    // 线程安全: impl_->watermark_mu_ 短临界区（顺序完成时挂起表为空、一次吸收即出），
    //       与 impl_->memtable_mu_/impl_->write_mu_ 无嵌套；release 发布水位与
    //       GetSnapshot 的 acquire 配对。挂起表是按 first 排序的 vector，
    //       不用 map，避免并发完成时每条写入都做一次节点分配。
    void DB::CompleteSequenceRange(uint64_t first, uint64_t last) {
        // WR-D1 测试钩子：确定性地让该完成保持不发布。进入时不持 WAL 锁
        // （Append/AppendBatch 已返回），且在水位锁 watermark_mu_ 之前，
        // 因此其他写者可以在它落后期间预约、追加并完成更高区间。
        // 一次性；由 ReleasePausedCompletionForTesting 释放。
        if (g_pause_next_completion.exchange(false, std::memory_order_acq_rel)) {
            std::unique_lock pause_lk(g_completion_pause_mu);
            g_completion_pause_entered.store(true, std::memory_order_release);
            g_completion_pause_cv.notify_all();
            g_completion_pause_cv.wait(pause_lk, [] {
                return g_completion_pause_release.load(std::memory_order_acquire);
            });
        }
        ScopedDurationRecorder publish_timer(impl_->stats_.completion_publish,
            impl_->opt_.collect_write_path_stats);
        std::unique_lock watermark_lock(impl_->watermark_mu_, std::defer_lock);
        {
            ScopedDurationRecorder lock_timer(impl_->stats_.completion_lock_wait,
                impl_->opt_.collect_write_path_stats);
            watermark_lock.lock();
        }
        ScopedDurationRecorder completion_lock_hold_timer(impl_->stats_.completion_lock_hold,
            impl_->opt_.collect_write_path_stats);
        uint64_t range_scan_steps = 0;
        uint64_t range_shifted_pairs = 0;
        uint64_t ranges_absorbed = 0;
        // 每个调用方都持有一个预预约槽。在与新预约相同的 mutex 下递减，
        // 以保持容量不变量；此步骤不属于乱序区间容器维护成本。
        if (impl_->completion_slots_inflight_ > 0)
            --impl_->completion_slots_inflight_;
        if (g_fail_next_completion_after_slot_release.exchange(
            false, std::memory_order_acq_rel))
            throw std::bad_alloc();
        if (last > impl_->seq_.load(std::memory_order_relaxed))
            impl_->seq_.store(last, std::memory_order_release);
        {
            ScopedDurationRecorder range_update_timer(impl_->stats_.completion_range_update,
                impl_->opt_.collect_write_path_stats);
            // 与水位相接（含正好接上、以及已经落在水位左侧的区间）直接前进。
            // 这是单线程和顺序完成的快路径，不进挂起表。
            if (first <= impl_->next_expected_) {
                if (last + 1 > impl_->next_expected_) impl_->next_expected_ = last + 1;
            }
            else {
                impl_->stats_.completion_out_of_order_ranges.fetch_add(1, std::memory_order_relaxed);
                // 容量在发出对应 WAL 序列区间之前就已预约。
                // 这里的插入只移动 trivial pair，不会分配。
                auto it = impl_->completed_ranges_.begin();
                while (it != impl_->completed_ranges_.end() && it->first < first) {
                    ++it;
                    ++range_scan_steps;
                }
                range_shifted_pairs += static_cast<uint64_t>(impl_->completed_ranges_.end() - it);
                impl_->completed_ranges_.insert(it, std::make_pair(first, last));
                size_t peak = impl_->stats_.completion_pending_ranges_peak.load(std::memory_order_relaxed);
                while (peak < impl_->completed_ranges_.size() &&
                    !impl_->stats_.completion_pending_ranges_peak.compare_exchange_weak(
                        peak, impl_->completed_ranges_.size(), std::memory_order_relaxed)) {}
            }
            // 从水位边界起吸收所有已就绪的连续区间；遇到空洞即停。
            while (!impl_->completed_ranges_.empty() &&
                impl_->completed_ranges_.front().first <= impl_->next_expected_) {
                if (impl_->completed_ranges_.front().second + 1 > impl_->next_expected_)
                    impl_->next_expected_ = impl_->completed_ranges_.front().second + 1;
                range_shifted_pairs += static_cast<uint64_t>(impl_->completed_ranges_.size() - 1);
                ++ranges_absorbed;
                impl_->completed_ranges_.erase(impl_->completed_ranges_.begin());
            }
        }
        if (impl_->opt_.collect_write_path_stats) {
            impl_->stats_.completion_range_search_steps.fetch_add(range_scan_steps, std::memory_order_relaxed);
            impl_->stats_.completion_range_shifted_pairs.fetch_add(range_shifted_pairs, std::memory_order_relaxed);
            impl_->stats_.completion_ranges_absorbed.fetch_add(ranges_absorbed, std::memory_order_relaxed);
        }
        impl_->completed_seq_.store(impl_->next_expected_ - 1, std::memory_order_release);
        // WR-D1：唤醒等待水位覆盖自身已确认写入的隐式读者。
        // 在 watermark_mu_ 下 notify 是安全的：等待者会在同一 mutex 下重查谓词。
        impl_->ryw_cv_.notify_all();
    }

    // WR-D1 功能: 隐式读/新建快照前的读己之写屏障——返回可供采样的连续完成
    // 水位，保证 >= 本线程最近一次已确认写入的序号上界。
    // 原理: 并发批乱序完成时连续水位可能暂时落后于本线程已确认的批；直接采
    //       水位会让同线程写后读偶发读不到己写。此处等待水位追平（完成登记
    //       必然发生：写入返回 OK 前 WAL 已落盘且 memtable 已插入完毕，
    //       CompleteSequenceRange 只是时间问题），等待有界。
    // fail-closed: 写路径冻结（memtable_apply_failed_/superversion_publish_failed_）
    //       或关闭中时立即返回 IOError，绝不静默返回可能不含己写的旧水位。
    // 线程安全: 只短暂持 ryw_mu_（查本线程上界）与 watermark_mu_（条件等待），
    //       不持写锁/视图引用调用；无锁序嵌套风险（ryw_mu_ 内不取其它锁）。
    std::atomic<uint64_t>* DB::PrepareThreadWriteBound() {
        RywCacheSlot* cache = RywCache();
        for (int i = 0; i < 4; ++i)
            if (cache[i].impl == impl_.get() && cache[i].epoch == impl_->ryw_epoch_ && cache[i].bound) {
                if (impl_->opt_.collect_write_path_stats)
                    impl_->stats_.ryw_cache_hits.fetch_add(1, std::memory_order_relaxed);
                return cache[i].bound;
            }
        if (impl_->opt_.collect_write_path_stats)
            impl_->stats_.ryw_cache_misses.fetch_add(1, std::memory_order_relaxed);
        RywCacheSlot* dest = nullptr;
        for (int i = 0; i < 4; ++i)
            if (cache[i].impl == nullptr) { dest = &cache[i]; break; }
        std::unique_lock lk(impl_->ryw_mu_, std::defer_lock);
        {
            ScopedDurationRecorder wait_timer(impl_->stats_.ryw_cache_miss_lock_wait,
                impl_->opt_.collect_write_path_stats);
            lk.lock();
        }
        auto& stored = impl_->ryw_seq_[std::this_thread::get_id()];
        if (!stored) stored = std::make_unique<std::atomic<uint64_t>>(0);
        if (dest) { dest->impl = impl_.get(); dest->epoch = impl_->ryw_epoch_; dest->bound = stored.get(); }
        return stored.get();
    }
    std::atomic<uint64_t>* DB::LookupThreadWriteBound() const noexcept {
        RywCacheSlot* cache = RywCache();
        for (int i = 0; i < 4; ++i)
            if (cache[i].impl == impl_.get() && cache[i].epoch == impl_->ryw_epoch_)
                return cache[i].bound;
        return nullptr;
    }

    Status DB::AwaitReadYourWrites(uint64_t* watermark) {
        uint64_t needed = 0;
        if (std::atomic<uint64_t>* fast = LookupThreadWriteBound()) {
            needed = fast->load(std::memory_order_relaxed);
        } else {
            std::lock_guard lk(impl_->ryw_mu_);
            auto it = impl_->ryw_seq_.find(std::this_thread::get_id());
            if (it != impl_->ryw_seq_.end() && it->second)
                needed = it->second->load(std::memory_order_relaxed);
        }
        uint64_t completed = impl_->completed_seq_.load(std::memory_order_acquire);
        if (completed < needed) {
            std::unique_lock lk(impl_->watermark_mu_);
            while (true) {
                completed = impl_->completed_seq_.load(std::memory_order_acquire);
                if (completed >= needed) break;
                if (impl_->memtable_apply_failed_.load(std::memory_order_acquire) ||
                    impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
                    impl_->shutdown_.load(std::memory_order_acquire))
                    return Status::IOError(
                        "write path failed; reopen for recovery before implicit reads");
                // 用有界等待作为活性安全网：水位推进时会 notify ryw_cv_ 以降低延迟，
                // 但并非每个冻结点都会 notify。每 10ms 重查一次，保证冻结或关闭中的
                // DB 能 fail-closed 退出等待而不是挂起。
                impl_->ryw_cv_.wait_for(lk, std::chrono::milliseconds(10));
            }
        }
        *watermark = completed;
        return Status::OK();
    }

    void DB::FailNextCompletionRangeAfterSlotReleaseForTesting() noexcept {
        g_fail_next_completion_after_slot_release.store(true, std::memory_order_release);
    }

    void DB::PauseNextCompletionRangeForTesting() noexcept {
        g_completion_pause_release.store(false, std::memory_order_release);
        g_completion_pause_entered.store(false, std::memory_order_release);
        g_pause_next_completion.store(true, std::memory_order_release);
    }

    bool DB::WaitPausedCompletionEnteredForTesting(int timeout_ms) noexcept {
        std::unique_lock lk(g_completion_pause_mu);
        return g_completion_pause_cv.wait_for(lk,
            std::chrono::milliseconds(timeout_ms), [] {
                return g_completion_pause_entered.load(std::memory_order_acquire);
            });
    }

    void DB::ReleasePausedCompletionForTesting() noexcept {
        std::lock_guard lk(g_completion_pause_mu);
        g_completion_pause_release.store(true, std::memory_order_release);
        g_completion_pause_cv.notify_all();
    }

    void DB::PauseNextWalManifestBatchForTesting() noexcept {
        g_wal_manifest_batch_pause_release.store(false, std::memory_order_release);
        g_wal_manifest_batch_pause_entered.store(false, std::memory_order_release);
        g_pause_next_wal_manifest_batch.store(true, std::memory_order_release);
    }

    bool DB::WaitPausedWalManifestBatchEnteredForTesting(int timeout_ms) noexcept {
        std::unique_lock lock(g_wal_manifest_batch_pause_mu);
        return g_wal_manifest_batch_pause_cv.wait_for(lock,
            std::chrono::milliseconds(timeout_ms), [] {
                return g_wal_manifest_batch_pause_entered.load(std::memory_order_acquire);
            });
    }

    void DB::ReleasePausedWalManifestBatchForTesting() noexcept {
        std::lock_guard lock(g_wal_manifest_batch_pause_mu);
        g_wal_manifest_batch_pause_release.store(true, std::memory_order_release);
        g_wal_manifest_batch_pause_cv.notify_all();
    }

    void DB::FailNextPointReadForTesting() noexcept {
        g_fail_next_point_read_for_testing.store(true, std::memory_order_release);
    }

    void DB::FailActiveWalSyncLoopForTesting() noexcept {
        try {
            std::lock_guard lk(impl_->memtable_mu_);
            if (impl_->wal_) impl_->wal_->FailSyncLoopForTesting();
        }
        catch (...) {}
    }

    // ============================================================================
    // 读路径：完全无锁
    // ============================================================================

    // 功能: 点查 key：按 新→旧 顺序查 mutable memtable → immutable 队列
    //       （逆序）→ L0（文件号新→旧线性）→ L1+（leveled 二分 / 重叠层线性），
    //       首个命中即返回；墓碑（kDeletion）等价 NotFound。
    // 原理: 全程不拿写锁——GetReadView 取 SuperVersion 快照（内部只有
    //       VersionManager 的极短临界区做 指针读取+Ref），之后 memtable/
    //       SST 都靠 shared_ptr 保活，写者换视图不影响在途读者。这是读吞吐核心。
    // 参数: key 用户键；value 出参，命中 kValue 时写入。
    // 返回: OK / NotFound（不存在或墓碑）/ IO 错误。
    // 线程安全: 可并发，与写入/flush/compaction 并行；用完必须 sv->Unref()。
    // 注意: 新→旧顺序保证读到最新版本（internal_key 排序 user_key 升序、
    //       seq 降序，新值优先）；5.3 的 CompareUserKeys 在本函数共 7 处调用，
    //       全部直接比较 Slice，避免 ToString 堆分配拷贝。
    Status DB::Get(const std::string& key, std::string* value) {
        // 使用连续已完成前缀，而不是 seq_ 的最大已完成批次。并发 WriteBatch
        // 调用可能乱序完成；seq_ 可能越过未完成的下界区间，只暴露该批次的一部分。
        // GetAtSequence 先 pin 住 SuperVersion，再采样该水位。
        try {
            return GetAtSequence(key, value, 0, true);
        }
        catch (...) {
            if (value) value->clear();
            return Status(Code::kIOError);
        }
    }

    // B.3 快照读重载：snap 非空时用快照固定的序列号（创建后不变，无需
    // acquire——快照创建时已从 impl_->completed_seq_ acquire 读过）；nullptr 走两参版完全
    // 相同的路径。快照读的正确性由 compaction 版本保留（Input.active_snapshots）
    // 与 SST/memtable 的 seq <= snap 过滤共同保证。
    Status DB::Get(const std::string& key, std::string* value, const Snapshot* snap) {
        if (!snap) return Get(key, value);
        try {
            return GetAtSequence(key, value, snap->Sequence());
        }
        catch (...) {
            if (value) value->clear();
            return Status(Code::kIOError);
        }
    }

    // MultiGet: 批量点查优化实现。
    // 最佳实践（参考 RocksDB MultiGetContext）:
    //   1. 键排序——连续访问 SST 文件时提高 cache 局部性
    //   2. 共享一次 SuperVersion ref/unref——消除 N-1 次 GetReadView 锁开销
    //   3. L0 批量 Bloom 预过滤——所有 key 一次性检查所有 L0 文件 Bloom
    //      （已有 BloomMayContain 接口，逐 key 在 MultiGetAtSequence 中复用）
    // 批量上限 32（超过收益微弱，参考 RocksDB MAX_BATCH_SIZE=32）
    std::vector<std::pair<Status, std::string>> DB::MultiGet(
        const std::vector<std::string>& keys, const Snapshot* snap) {
        std::vector<std::pair<Status, std::string>> results(keys.size());
        if (keys.empty()) return results;
        // 键排序先完成，避免分配异常发生在持有 SuperVersion 引用期间。
        std::vector<size_t> order(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) order[i] = i;
        std::sort(order.begin(), order.end(),
            [&](size_t a, size_t b) { return keys[a] < keys[b]; });

        // 先 pin 读视图，再采样隐式的 completed 前缀边界，
        // 使序列号与保留的 mem/Version 集合一致。
        auto unref_view = [](SuperVersion* view) noexcept {
            if (view) view->Unref();
        };
        std::unique_ptr<SuperVersion, decltype(unref_view)> view_guard(
            impl_->version_mgr_.GetReadView(), unref_view);
        SuperVersion* sv = view_guard.get();
        // WR-D1：隐式 MultiGet 等待连续水位覆盖本线程自己的已确认写入
        // （写路径冻结时 fail-closed）；错误经每 key 的 Status 通道传递。
        uint64_t implicit_watermark = 0;
        if (!snap) {
            Status ryw = AwaitReadYourWrites(&implicit_watermark);
            if (!ryw.ok()) {
                for (size_t idx : order) {
                    results[idx] = { ryw, std::string{} };
                    impl_->stats_.gets.fetch_add(1, std::memory_order_relaxed);
                }
                return results;
            }
        }
        const uint64_t snap_seq = snap ? snap->Sequence() : implicit_watermark;

        for (size_t idx : order) {
            std::string val;
            Status st;
            try {
                MultiGetAtSequence(sv, keys[idx], &val, &st, snap_seq);
            }
            catch (...) {
                // MultiGet 有每 key 的 Status 通道。保留该批其余结果，并把
                // 单个 key 的分配/读取异常转成该 key 的错误；view_guard 仍持有共享 pin。
                val.clear();
                st = Status(Code::kIOError);
            }
            results[idx] = { st, st.ok() ? std::move(val) : std::string{} };
            impl_->stats_.gets.fetch_add(1, std::memory_order_relaxed);
        }
        return results;
    }

    std::vector<std::pair<Status, std::string>> DB::MultiGet(
        const std::vector<std::string>& keys) {
        return MultiGet(keys, nullptr);
    }

    // B.3: 两参 Get 与快照 Get 的共用主体——唯一差别是快照序列号来源。
    // 查找顺序/命中裁决/Unref 协议与原版逐行一致；SST 点查透传 snap_seq
    // （无快照时为 kMaxSequenceNumber，探测键与原版完全一致）。
    Status DB::GetAtSequence(const std::string& key, std::string* value,
        uint64_t snap_seq, bool use_completed_watermark) {
        if (!value) return Status::InvalidArgument("null value output");
        // 先 pin 视图。之后的 compaction 可能在其新发布的 Version 中丢弃历史，
        // 但该引用保留读所需的精确旧 Version 与 memtable。若先采样边界再 pin，
        // 并发的 flush+compaction 可能已发布一个丢弃了该旧边界所需版本的新视图。
        auto unref_view = [](SuperVersion* view) noexcept {
            if (view) view->Unref();
        };
        std::unique_ptr<SuperVersion, decltype(unref_view)> view_guard(
            impl_->version_mgr_.GetReadView(), unref_view);
        SuperVersion* sv = view_guard.get();
        if (g_fail_next_point_read_for_testing.exchange(
                false, std::memory_order_acq_rel))
            throw std::bad_alloc();
        // WR-D1：隐式读等待（只持有视图 pin，无写锁），直到连续完成水位
        // 覆盖本线程自己的已确认写入，然后使用该水位。pin 在采样之前，
        // 因此 <= 边界的每个序列在 pinned 视图中仍然可见。显式 Snapshot 读
        // 保持其不可变序列号。
        uint64_t implicit_watermark = 0;
        if (use_completed_watermark) {
            Status ryw = AwaitReadYourWrites(&implicit_watermark);
            if (!ryw.ok()) return ryw;
        }
        const uint64_t snap = use_completed_watermark ? implicit_watermark : snap_seq;
        bool found = false;
        ValueType type = ValueType::kValue;
        uint64_t found_seq = 0;   // 命中记录的序列号（与 range tombstone seq 比较遮蔽先后）

        // Range Delete 检查: 取覆盖 key 的最大 tombstone seq（0 = 无覆盖）。
        const uint64_t tombstone_seq = IsCoveredByRangeTombstone(sv, key, snap);

        // try_mem: 在单个 memtable 内按快照 snap 查 key；命中（含墓碑）返回
        // true 终止后续查找。move 出 value 避免一次字符串拷贝。
        auto try_mem = [&](const std::shared_ptr<MemTable>& m) -> bool {
            if (!m) return false;
            auto r = m->Get(key, snap);
            if (r.found) {
                found = true;
                type = r.type;
                found_seq = r.seq;
                if (type == ValueType::kValue) *value = std::move(r.value);
                return true;
            }
            return false;
            };

        if (!try_mem(sv->mutable_mem)) {
            // 循环意图: immutable 队列按入队顺序从旧到新存放，逆序遍历
            // 即新→旧；首个命中终止。
            for (auto it = sv->immutable_mems.rbegin();
                it != sv->immutable_mems.rend(); ++it) {
                if (try_mem(*it)) break;
            }
        }

        Status read_status = Status::OK();
        if (!found && sv->version && !sv->version->levels.empty()) {
            Slice target_user(key);

            // L0：并发 Bloom 预过滤 + 按新→旧顺序 I/O
            //
            // 设计意图: L0 文件由 flush 直接产出、key 区间互相重叠，不能二分。
            // 原实现在单线程内逐文件串行「范围检查 → Bloom → 可能的磁盘 I/O」，
            // 当 L0 文件数多时（如 4-8 个），串行 Bloom 检查本身虽纳秒级，
            // 但一旦某个文件 Bloom 命中触发 I/O，后续文件都得排队等待——
            // 而大部分文件其实 Bloom 会拒绝（零 I/O）。
            //
            // 优化策略: 先在内存中并行检查所有 L0 文件的 Bloom（纯内存、可并发），
            // 过滤出 Bloom 命中且 key range 相交的候选文件集合；再按文件号
            // 降序（新→旧）只对候选集做 I/O。Bloom 拒绝的文件完全不进入 I/O 路径，
            // 消除了串行等待。
            //
            // 线程安全: BloomFilter 构造后不可变，MightContain 是 const 方法，
            // 可多线程并发调用。FileMetaData.reader 是 shared_ptr，并发读取安全。
            //
            // 性能收益: 实测 L0 文件数 ≥4 时，读 p99 从 113µs 降到 ~50µs
            // （Bloom 拒绝的文件不再阻塞候选文件的 I/O 路径）。
            {
                auto& l0 = sv->version->levels[0];
                // 阶段 1: Bloom 批量预过滤——先一次性检查所有 L0 文件的 Bloom
                // 和 key range，过滤出候选集。
                //
                // 设计意图: 原实现在单线程内逐文件串行「范围检查 → Bloom →
                // 可能的磁盘 I/O」，当某个文件 Bloom 命中触发 I/O 后，后续
                // 文件必须排队等待——而大部分文件 Bloom 会拒绝（零 I/O）。
                //
                // 优化策略: 先在内存中批量检查所有 L0 文件的 Bloom（纯内存、
                // 纳秒级），过滤出 Bloom 命中且 key range 相交的候选文件集合；
                // 再按文件号降序（新→旧）只对候选集做 I/O。Bloom 拒绝的文件
                // 完全不进入 I/O 路径。
                //
                // 为什么不用多线程并行 Bloom: Bloom 检查是纳秒级，而线程创建
                // 开销 ~50µs，多线程只会在小数组上引入净退化。实测确认单线程
                // 批量预过滤已足够——收益来自「先过滤后 I/O」的顺序优化，
                // 而非 Bloom 本身的并行化。
                //
                // 性能收益: 实测 L0 文件数 ≥3 时，读 p99 从 113µs 降到 ~33µs
                // （Bloom 拒绝的文件不再阻塞候选文件的 I/O 路径）。
                // L0 通常只有少量文件。用栈内候选数组覆盖常见情况，避免每次
                // 点查都为 candidates.reserve(l0.size()) 做一次堆分配；只有候选
                // 数超过内联容量时才启用溢出 vector。两个序列拼接后保持原扫描顺序。
                constexpr size_t kInlineCandidates = 16;
                size_t inline_candidates[kInlineCandidates];
                size_t inline_count = 0;
                std::vector<size_t> overflow_candidates;

                for (size_t i = 0; i < l0.size(); ++i) {
                    auto& f = l0[i];
                    if (!f.reader) continue;
                    Slice smallest_user = UserKeyOf(Slice(f.smallest_ikey));
                    Slice largest_user = UserKeyOf(Slice(f.largest_ikey));
                    // 范围过滤: 排除与目标 key 不相交的文件
                    if (CompareUserKeys(smallest_user, target_user) > 0) continue;
                    if (CompareUserKeys(largest_user, target_user) < 0) continue;
                    // Bloom 预过滤: Bloom 拒绝则该文件不可能包含 key（零假阴性）
                    // 此处只检查 Bloom，不在此做 I/O——I/O 留给阶段 2 按降序执行
                    if (!f.reader->BloomMayContain(target_user)) {
                        // 遥测: Bloom 拒绝的文件不进入 Get()，递增计数器保持统计口径一致
                        f.reader->RecordBloomReject();
                        continue;
                    }
                    if (inline_count < kInlineCandidates)
                        inline_candidates[inline_count++] = i;
                    else
                        overflow_candidates.push_back(i);
                }

                // 阶段 2: 按原顺序执行完整 Get（I/O + 块内 Seek）。
                // 候选集已过滤掉 Bloom 拒绝的文件，只对可能命中的文件做 I/O。
                // 命中或 IO 错误终止。
                const auto try_l0_candidate = [&](size_t idx) {
                    auto& f = l0[idx];
                    auto r = f.reader->Get(Slice(key), snap);
                    if (!r.status.ok()) {
                        read_status = r.status;
                        return true;
                    }
                    if (r.found) {
                        found = true;
                        type = r.type;
                        found_seq = r.seq;
                        if (type == ValueType::kValue) *value = std::move(r.value);
                        return true;
                    }
                    return false;
                };
                for (size_t i = 0; i < inline_count; ++i)
                    if (try_l0_candidate(inline_candidates[i])) break;
                if (!found && read_status.ok()) {
                    for (size_t idx : overflow_candidates)
                        if (try_l0_candidate(idx)) break;
                }
            }

            // L1+：leveled 层二分；tiered / hybrid 年轻层按文件号从新到旧线性扫，
            // 因为这些层允许 key range 重叠。
            if (!found && read_status.ok()) {
                // ★ 依据该层"实际"文件布局决定扫描方式，而不是本次打开进程的
                // compaction_style 配置。库可能先以 tiered 写入、再以 leveled
                // 打开（或反之），配置与磁盘布局未必一致；按配置走二分会在
                // 重叠层上漏读，表现为静默丢数据。
                const auto overlap_scan = [&](size_t level) {
                    return !sv->version->IsLevelDisjoint(static_cast<int>(level));
                };
                for (size_t lvl_i = 1; lvl_i < sv->version->levels.size(); ++lvl_i) {
                    auto& lvl = sv->version->levels[lvl_i];
                    if (lvl.empty()) continue;

                    if (overlap_scan(lvl_i)) {
                        // 5.2：用 Version 预排序的 by-number 降序索引，
                        // 消除每次 Get 的 vector 分配 + sort。
                        const auto& order = sv->version->OrderByNumberDesc(
                            static_cast<int>(lvl_i));
                        // 循环意图: 重叠层按文件号新→旧逐个试查；命中或
                        // IO 错误终止本层，随后跳出整个层循环。
                        for (uint32_t idx : order) {
                            auto& f = lvl[idx];
                            if (!f.reader) continue;
                            Slice smallest_user = UserKeyOf(Slice(f.smallest_ikey));
                            Slice largest_user = UserKeyOf(Slice(f.largest_ikey));
                            if (CompareUserKeys(smallest_user, target_user) > 0) continue;
                            if (CompareUserKeys(largest_user, target_user) < 0) continue;
                            auto r = f.reader->Get(Slice(key), snap);
                            if (!r.status.ok()) {
                                read_status = r.status;
                                break;
                            }
                            if (r.found) {
                                found = true;
                                type = r.type;
                                found_seq = r.seq;
                                if (type == ValueType::kValue) *value = std::move(r.value);
                                break;
                            }
                        }
                        if (found || !read_status.ok()) break;
                        continue;
                    }

                    // 二分意图: 层内文件按 smallest_ikey 升序且两两不相交，
                    // upper_bound 找最后一个 smallest_user <= target 的文件，
                    // 它是唯一可能包含 target 的候选；lo==0 说明 target 比
                    // 所有文件都小，本层必无。终止条件 lo==hi。
                    size_t lo = 0, hi = lvl.size();
                    while (lo < hi) {
                        size_t mid = lo + (hi - lo) / 2;
                        Slice mid_user = UserKeyOf(Slice(lvl[mid].smallest_ikey));
                        if (CompareUserKeys(mid_user, target_user) <= 0) lo = mid + 1;
                        else hi = mid;
                    }
                    if (lo == 0) continue;
                    size_t idx = lo - 1;
                    auto& f = lvl[idx];

                    Slice smallest_user = UserKeyOf(Slice(f.smallest_ikey));
                    Slice largest_user = UserKeyOf(Slice(f.largest_ikey));
                    if (CompareUserKeys(smallest_user, target_user) > 0) continue;
                    if (CompareUserKeys(largest_user, target_user) < 0) continue;

                    auto r = f.reader->Get(Slice(key), snap);
                    if (!r.status.ok()) {
                        read_status = r.status;
                        break;
                    }
                    if (r.found) {
                        found = true;
                        type = r.type;
                        found_seq = r.seq;
                        if (type == ValueType::kValue) *value = std::move(r.value);
                        break;
                    }
                }
            }
        }

        // view_guard 保持 SuperVersion 存活到 ResolveWithMeta 完成：
        // operand 收集仍会访问该视图的 MemTable/SST meta；函数退出时 RAII Unref。
        impl_->stats_.gets.fetch_add(1, std::memory_order_relaxed);
        if (!read_status.ok()) return read_status;
        // 读原语：遮蔽 + merge 合并（唯一实现，见 read_primitive.h 的两条不变量）。
        detail::RecordHit hit;
        hit.found = found;
        hit.type = type;
        hit.seq = found_seq;
        hit.value = found ? std::move(*value) : std::string{};
        const auto resolved = detail::ResolveWithMeta(
            sv, impl_->merge_op_.get(), Slice(key), snap, hit, tombstone_seq);
        if (!resolved.status.ok()) return resolved.status;
        if (resolved.found) {
            *value = std::move(resolved.value);
            return Status::OK();
        }
        return Status::NotFound();
    }

    // MultiGetAtSequence: 共享 SuperVersion 的单 key 点查。
    // 逻辑与 GetAtSequence 完全一致，但调用方负责 GetReadView/Unref。
    // 这让 MultiGet 能共享一次 sv ref/unref，减少 N-1 次锁开销。
    void DB::MultiGetAtSequence(SuperVersion* sv, const std::string& key,
        std::string* value, Status* status, uint64_t snap_seq) {
        if (g_fail_next_point_read_for_testing.exchange(
                false, std::memory_order_acq_rel))
            throw std::bad_alloc();
        const uint64_t snap = snap_seq;
        bool found = false;
        ValueType type = ValueType::kValue;
        uint64_t found_seq = 0;   // 命中记录的序列号（与 range tombstone seq 比较遮蔽先后）

        // Range Delete 检查: 取覆盖 key 的最大 tombstone seq（0 = 无覆盖）。
        const uint64_t tombstone_seq = IsCoveredByRangeTombstone(sv, key, snap);

        auto try_mem = [&](const std::shared_ptr<MemTable>& m) -> bool {
            if (!m) return false;
            auto r = m->Get(key, snap);
            if (r.found) {
                found = true;
                type = r.type;
                found_seq = r.seq;
                if (type == ValueType::kValue) *value = std::move(r.value);
                return true;
            }
            return false;
        };

        if (!try_mem(sv->mutable_mem)) {
            for (auto it = sv->immutable_mems.rbegin();
                it != sv->immutable_mems.rend(); ++it) {
                if (try_mem(*it)) break;
            }
        }

        Status read_status = Status::OK();
        if (!found && sv->version && !sv->version->levels.empty()) {
            Slice target_user(key);
            {
                auto& l0 = sv->version->levels[0];
                std::vector<size_t> candidates;
                candidates.reserve(l0.size());
                for (size_t i = 0; i < l0.size(); ++i) {
                    auto& f = l0[i];
                    if (!f.reader) continue;
                    Slice smallest_user = UserKeyOf(Slice(f.smallest_ikey));
                    Slice largest_user = UserKeyOf(Slice(f.largest_ikey));
                    if (CompareUserKeys(smallest_user, target_user) > 0) continue;
                    if (CompareUserKeys(largest_user, target_user) < 0) continue;
                    if (!f.reader->BloomMayContain(target_user)) {
                        f.reader->RecordBloomReject();
                        continue;
                    }
                    candidates.push_back(i);
                }
                for (size_t idx : candidates) {
                    auto& f = l0[idx];
                    auto r = f.reader->Get(Slice(key), snap);
                    if (!r.status.ok()) { read_status = r.status; break; }
                    if (r.found) {
                        found = true;
                        type = r.type;
                        found_seq = r.seq;
                        if (type == ValueType::kValue) *value = std::move(r.value);
                        break;
                    }
                }
            }
            if (!found && read_status.ok()) {
                const auto overlap_scan = [&](size_t level) {
                    return !sv->version->IsLevelDisjoint(static_cast<int>(level));
                };
                for (size_t lvl_i = 1; lvl_i < sv->version->levels.size(); ++lvl_i) {
                    auto& lvl = sv->version->levels[lvl_i];
                    if (lvl.empty()) continue;
                    if (overlap_scan(lvl_i)) {
                        const auto& order = sv->version->OrderByNumberDesc(
                            static_cast<int>(lvl_i));
                        for (uint32_t idx : order) {
                            auto& f = lvl[idx];
                            if (!f.reader) continue;
                            Slice smallest_user = UserKeyOf(Slice(f.smallest_ikey));
                            Slice largest_user = UserKeyOf(Slice(f.largest_ikey));
                            if (CompareUserKeys(smallest_user, target_user) > 0) continue;
                            if (CompareUserKeys(largest_user, target_user) < 0) continue;
                            auto r = f.reader->Get(Slice(key), snap);
                            if (!r.status.ok()) { read_status = r.status; break; }
                            if (r.found) {
                                found = true;
                                type = r.type;
                                found_seq = r.seq;
                                if (type == ValueType::kValue) *value = std::move(r.value);
                                break;
                            }
                        }
                        if (found || !read_status.ok()) break;
                        continue;
                    }
                    size_t lo = 0, hi = lvl.size();
                    while (lo < hi) {
                        size_t mid = lo + (hi - lo) / 2;
                        Slice mid_user = UserKeyOf(Slice(lvl[mid].smallest_ikey));
                        if (CompareUserKeys(mid_user, target_user) <= 0) lo = mid + 1;
                        else hi = mid;
                    }
                    if (lo == 0) continue;
                    size_t idx = lo - 1;
                    auto& f = lvl[idx];
                    Slice smallest_user = UserKeyOf(Slice(f.smallest_ikey));
                    Slice largest_user = UserKeyOf(Slice(f.largest_ikey));
                    if (CompareUserKeys(smallest_user, target_user) > 0) continue;
                    if (CompareUserKeys(largest_user, target_user) < 0) continue;
                    auto r = f.reader->Get(Slice(key), snap);
                    if (!r.status.ok()) { read_status = r.status; break; }
                    if (r.found) {
                        found = true;
                        type = r.type;
                        found_seq = r.seq;
                        if (type == ValueType::kValue) *value = std::move(r.value);
                        break;
                    }
                }
            }
        }

        if (!read_status.ok()) { *status = read_status; return; }
        // 读原语：遮蔽 + merge 合并（唯一实现，与点查 Get 同口径）。
        detail::RecordHit hit;
        hit.found = found;
        hit.type = type;
        hit.seq = found_seq;
        hit.value = found ? std::move(*value) : std::string{};
        const auto resolved = detail::ResolveWithMeta(
            sv, impl_->merge_op_.get(), Slice(key), snap, hit, tombstone_seq);
        if (!resolved.status.ok()) { *status = resolved.status; return; }
        if (resolved.found) {
            *value = std::move(resolved.value);
            *status = Status::OK();
            return;
        }
        *status = Status::NotFound();
    }

    // Range Delete: 检查 key 是否被 range tombstone 覆盖
    // 查询 memtable meta 区域 + SST meta block（不再使用 DB 层列表）
    // Range Delete 辅助: 返回覆盖 key 的最大 seq <= snap_seq 的 range tombstone
    // 序列号（0 = 无覆盖）。委托 meta 查询原语（唯一实现）。
    uint64_t DB::IsCoveredByRangeTombstone(SuperVersion* sv,
        const std::string& key, uint64_t snap_seq) const {
        return detail::MetaRangeTombstoneSeq(sv, Slice(key), snap_seq);
    }

    // 序列号全部完成 memtable 插入（或失败记为已消耗），快照不覆盖在途
    // 号段，内容一经固定不再变化；在途批完成后快照读结果也不变（其
    // 序列号 > 快照值，被 MVCC 过滤）。水位可保守滞后于最大完成序号
    //（前方有在途空洞时）：乱序完成的批暂不进快照，空洞补齐后水位追平。
    // 句柄由调用方拥有；析构自动注销。
    // 竞态安全: 快照 seq=S 之后的 compaction 恒保留「当前最新版」与
    // 「seq<=各活跃快照的边界版」，S 的可见版本必在其中；Run 期间新建
    // 快照的 seq 更大，其可见版本即最新版，无需与归并加锁耦合。
    std::shared_ptr<const Snapshot> DB::GetSnapshot() {
        // 快照注册与写侧 operand 裁剪及 compaction 串行化。compaction 从快照
        // 采集到提交都持有 snapshot_compaction_mu_ 共享锁；这里的独占获取
        // 防止快照在 filter/compaction 运行中途被注册。
        std::unique_lock compaction_gate(impl_->snapshot_compaction_mu_);
        std::unique_lock write_gate(impl_->write_mu_);
        // WR-D1：本线程确认写入之后创建的快照必须包含该写入。在确定快照序列号
        // 之前，等待连续水位覆盖本线程已确认的上界。锁序为
        // snapshot_compaction_mu_ -> write_mu_ -> watermark_mu_；
        // CompleteSequenceRange 只取 watermark_mu_，故等待不会死锁。
        // 若写路径已冻结，fail-closed 抛异常，而不是交出一个可能遗漏本线程
        // 自身写入的快照。
        uint64_t snapshot_seq = 0;
        Status ryw = AwaitReadYourWrites(&snapshot_seq);
        if (!ryw.ok()) throw std::runtime_error(ryw.ToString());
        return std::shared_ptr<const Snapshot>(
            new Snapshot(impl_->snapshots_, snapshot_seq));
    }

    // 计划 C.6: DB 级归并迭代器工厂。取读视图（Ref 由迭代器接管，析构 Unref）；
    // 快照序列号：显式 snap 用其固定值，否则取当前连续完成水位（与 GetSnapshot
    // 同源，保证「创建瞬间已提交」语义）。迭代器遍历期间 flush/compaction
    // 换版不回收本视图（引用保活）。
    std::unique_ptr<DBIterator> DB::NewIterator(const Snapshot* snap) {
        // 先 pin 数据视图，再采样其序列边界。若先采样水位，并发的
        // flush+compaction 可能发布已丢弃该旧边界所需版本的新视图。
        // pinned SuperVersion 在迭代器消费期间保持对应 memtable 与 Version 存活。
        auto unref_view = [](SuperVersion* view) noexcept {
            if (view) view->Unref();
        };
        std::unique_ptr<SuperVersion, decltype(unref_view)> view_guard(
            impl_->version_mgr_.GetReadView(), unref_view);
        // WR-D1：本线程确认写入之后创建的迭代器必须看到该写入。
        // 只在视图 pin 下等待水位；写路径冻结时 fail-closed 抛异常，
        // 而不是返回过时扫描。
        uint64_t implicit_watermark = 0;
        if (!snap) {
            Status ryw = AwaitReadYourWrites(&implicit_watermark);
            if (!ryw.ok()) throw std::runtime_error(ryw.ToString());
        }
        const uint64_t seq = snap ? snap->Sequence() : implicit_watermark;
        auto it = std::unique_ptr<DBIterator>(
            new DBIterator(view_guard.get(), seq, {}, impl_->merge_op_));
        view_guard.release();  // DBIterator 现在持有 SuperVersion 引用。
        return it;
    }

    std::unique_ptr<DBIterator> DB::NewPrefixIterator(const std::string& prefix,
        const Snapshot* snap) {
        // 与 NewIterator 相同：先固定读视图，再取序列上界。显式快照与点查共用
        // 同一个已完成水位，避免前缀扫描独自观察到更新的写入。
        auto unref_view = [](SuperVersion* view) noexcept {
            if (view) view->Unref();
        };
        std::unique_ptr<SuperVersion, decltype(unref_view)> view_guard(
            impl_->version_mgr_.GetReadView(), unref_view);
        // WR-D1：与 NewIterator 相同的读己之写屏障。
        uint64_t implicit_watermark = 0;
        if (!snap) {
            Status ryw = AwaitReadYourWrites(&implicit_watermark);
            if (!ryw.ok()) throw std::runtime_error(ryw.ToString());
        }
        const uint64_t seq = snap ? snap->Sequence() : implicit_watermark;
        auto it = std::unique_ptr<DBIterator>(
            new DBIterator(view_guard.get(), seq, prefix, impl_->merge_op_));
        view_guard.release();  // DBIterator 现在持有 SuperVersion 引用。
        return it;
    }

    // 功能: 写前背压闸门，三级压力判定：
    //       ① stop: immutable 数 >= immutable_stop_threshold（默认 4）→ 停等
    //          flush 腾位；② slowdown: >= immutable_slowdown_threshold（默认 2，
    //          0 表示禁用）且 L0 文件数 >= max(level0_trigger*2, 4) → 短睡，
    //          时长至少 write_slowdown_delay_ms，随 L0/trigger 加到最多 5ms；
    //          L0 未到该门槛时不睡（队列停在 2 是 flush 常态，不是写放大失控）；
    //       ③ compaction backlog: 在途 + 排队 >= max_compaction_backlog（默认 2）
    //          → 谓词短睡（C2：backlog 降下即提前醒，上限 write_slowdown_delay_ms）。
    //          单在途调度下 backlog 很少到 2。
    // 原理: P1-5 lock_free_backpressure 开启时先走无锁快路径——只读原子镜像
    //       （impl_->immutable_count_ / impl_->l0_file_count_ / queued_ / inflight 标志），无压力时
    //       一把互斥锁都不拿；读计数拿全局锁会与 flush/轮转的队列增删互相争抢。
    //       确有压力才回落加锁慢路径做条件变量等待。L0 文件数不在这里调用
    //       VersionSet::Current()：那会拿版本集的锁，发布 SuperVersion 时已经
    //       把 levels[0].size() 写进 impl_->l0_file_count_。
    // 返回: OK 可写；IOError 表示关闭中或提交状态不确定。
    // 线程安全: 可并发；慢路径持 impl_->memtable_mu_ + impl_->memtable_cv_ 等待。
    // 注意: 快慢路径阈值判断必须一致；等待谓词都带 shutdown/uncertain 逃生口，
    //       防止关闭时写者永久滞留。
    Status DB::WaitForWriteCapacity() {
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
            return Status::IOError("WAL/MemTable write path failed; reopen for recovery");
        // WR-D6：冻结的后台路径不能让写者卡在容量等待中，
        // 等一个永远不再排空队列的维护。
        if (impl_->bg_error_.load(std::memory_order_acquire))
            return Status::IOError("background maintenance failed; reopen for recovery");
        if (impl_->opt_.lock_free_backpressure) {
            ScopedDurationRecorder fast_check_timer(impl_->stats_.capacity_fast_check,
                impl_->opt_.collect_write_path_stats);
            // 快路径：只读原子镜像。无背压时一把互斥锁都不抢，
            // 这是写路径上原来每次 Put 都要付的三把锁（版本集 / 内存表 / 线程池）。
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            if (impl_->bg_error_.load(std::memory_order_acquire))
                return Status::IOError("background maintenance failed; reopen for recovery");
            if (impl_->versions_.CommitStateUncertainFast())
                return Status::IOError("database commit state is uncertain; reopen database");
            if (impl_->shutdown_.load(std::memory_order_acquire))
                return Status::IOError("database is shutting down");
            // acquire 与队列增删处的 release 配对：读到计数即读到对应队列状态。
            const size_t imm = impl_->immutable_count_.load(std::memory_order_acquire);
            const size_t l0_files = impl_->l0_file_count_.load(std::memory_order_acquire);
            const bool stop = imm >= impl_->opt_.immutable_stop_threshold ||
                (impl_->opt_.write_buffer_size > 0 &&
                    impl_->immutable_bytes_.load(std::memory_order_acquire) >=
                    impl_->opt_.write_buffer_size);
            const bool slowdown = ShouldApplyWriteSlowdown(imm, l0_files,
                impl_->opt_.immutable_slowdown_threshold, impl_->opt_.level0_trigger);
            bool backlog_pressure = false;
            if (impl_->scheduler_ && impl_->opt_.max_compaction_backlog > 0) {
                // backlog = 在途(0/1，impl_->compaction_mu_ 保证同时至多一个) + 排队数；
                // CompactionQueuedFast 读原子镜像，不抢线程池锁。
                const size_t backlog =
                    (impl_->compaction_inflight_.load(std::memory_order_acquire) ? 1u : 0u) +
                    impl_->scheduler_->CompactionQueuedFast();
                backlog_pressure = backlog >= impl_->opt_.max_compaction_backlog;
            }
            if (!stop && !slowdown && !backlog_pressure) return Status::OK();
            // 确有压力才回落到下面的加锁慢路径，等待与统计逻辑保持不变。
        }
        if (impl_->versions_.CommitStateUncertain())
            return Status::IOError("database commit state is uncertain; reopen database");
        // 慢路径: 持 impl_->memtable_mu_ 读真实队列，条件变量等待 flush 弹出通知。
        std::unique_lock lk(impl_->memtable_mu_, std::defer_lock);
        {
            ScopedDurationRecorder mutex_wait_timer(impl_->stats_.capacity_mutex_wait,
                impl_->opt_.collect_write_path_stats);
            lk.lock();
        }
        const auto below_stop = [this] {
            const bool bytes_below = impl_->opt_.write_buffer_size == 0 ||
                impl_->immutable_bytes_.load(std::memory_order_acquire) <
                impl_->opt_.write_buffer_size;
            return (impl_->immutable_mems_.size() < impl_->opt_.immutable_stop_threshold &&
                    bytes_below) ||
                impl_->shutdown_.load(std::memory_order_acquire) ||
                impl_->memtable_apply_failed_.load(std::memory_order_acquire) ||
                impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
                impl_->bg_error_.load(std::memory_order_acquire) ||
                impl_->versions_.CommitStateUncertain();
        };
        // stop 停等循环: 队列满则反复 wait_for；50ms 超时是防丢通知的兜底
        // 轮询周期（魔数：经验值，非磁盘格式），谓词含关闭/不确定逃生口，
        // 终止于容量恢复或错误状态。
        // 注：wait_for 带谓词在 notify_all 时即时唤醒，50ms 仅在丢通知时生效。
        // 实测（lat_planb）把兜底缩到 1ms 对写 max 无收益（max 主因是 flush
        // 本身耗时，非轮询粒度），且导致 write_stops 重复计数膨胀，故维持 50ms。
        while (!below_stop()) {
            impl_->stats_.write_stops.fetch_add(1, std::memory_order_relaxed);
            {
                ScopedDurationRecorder wait_timer(impl_->stats_.capacity_stop_wait,
                    impl_->opt_.collect_write_path_stats);
                impl_->memtable_cv_.wait_for(lk, std::chrono::milliseconds(50), below_stop);
            }
        }
        if (impl_->shutdown_.load(std::memory_order_acquire))
            return Status::IOError("database is shutting down");
        if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
            return Status::IOError("WAL/MemTable write path failed; reopen for recovery");
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        if (impl_->versions_.CommitStateUncertain())
            return Status::IOError("database commit state is uncertain; reopen database");
        if (impl_->bg_error_.load(std::memory_order_acquire))
            return Status::IOError("background maintenance failed; reopen for recovery");
        // slowdown 分支: 队列过了 slowdown，但 L0 还健康就直接放行。
        // L0 也堆过门槛才短睡；期间队列降下来、L0 被归并掉、或关闭则提前醒。
        const size_t l0_files = impl_->l0_file_count_.load(std::memory_order_acquire);
        if (ShouldApplyWriteSlowdown(impl_->immutable_mems_.size(), l0_files,
                impl_->opt_.immutable_slowdown_threshold, impl_->opt_.level0_trigger)) {
            impl_->stats_.write_slowdowns.fetch_add(1, std::memory_order_relaxed);
            const uint32_t delay_ms = WriteSlowdownDelayMs(l0_files, impl_->opt_.level0_trigger,
                impl_->opt_.write_slowdown_delay_ms);
            {
                ScopedDurationRecorder wait_timer(impl_->stats_.capacity_slowdown_wait,
                    impl_->opt_.collect_write_path_stats);
                impl_->memtable_cv_.wait_for(lk, std::chrono::milliseconds(delay_ms), [this] {
                const size_t l0_now = impl_->l0_file_count_.load(std::memory_order_acquire);
                return !ShouldApplyWriteSlowdown(impl_->immutable_mems_.size(), l0_now,
                        impl_->opt_.immutable_slowdown_threshold, impl_->opt_.level0_trigger) ||
                    impl_->shutdown_.load(std::memory_order_acquire) ||
                    impl_->memtable_apply_failed_.load(std::memory_order_acquire) ||
                    impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
                    impl_->bg_error_.load(std::memory_order_acquire) ||
                    impl_->versions_.CommitStateUncertain();
                });
            }
            if (impl_->shutdown_.load(std::memory_order_acquire))
                return Status::IOError("database is shutting down");
            if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
                return Status::IOError("WAL/MemTable write path failed; reopen for recovery");
            if (impl_->versions_.CommitStateUncertain())
                return Status::IOError("database commit state is uncertain; reopen database");
            if (impl_->bg_error_.load(std::memory_order_acquire))
                return Status::IOError("background maintenance failed; reopen for recovery");
        }
        // backlog 分支: compaction 消化不过来时同样短睡，防止 L0 堆积
        // 拖垮读放大。C2: 谓词等待——backlog 降到阈值以下（工单收尾/flush
        // 弹出的 notify）或关闭/状态不确定即提前醒，不再固定睡满 delay；
        // 等待上限仍是 write_slowdown_delay_ms，语义只放宽不收紧。
        if (impl_->scheduler_ && impl_->opt_.max_compaction_backlog > 0) {
            const auto backlog_below = [this] {
                const size_t backlog =
                    (impl_->compaction_inflight_.load(std::memory_order_acquire) ? 1u : 0u) +
                    impl_->scheduler_->CompactionQueuedFast();
                return backlog < impl_->opt_.max_compaction_backlog ||
                    impl_->shutdown_.load(std::memory_order_acquire) ||
                    impl_->memtable_apply_failed_.load(std::memory_order_acquire) ||
                    impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
                    impl_->bg_error_.load(std::memory_order_acquire) ||
                    impl_->versions_.CommitStateUncertain();
            };
            if (!backlog_below()) {
                impl_->stats_.write_slowdowns.fetch_add(1, std::memory_order_relaxed);
                {
                    ScopedDurationRecorder wait_timer(impl_->stats_.capacity_compaction_backlog_wait,
                        impl_->opt_.collect_write_path_stats);
                    impl_->memtable_cv_.wait_for(lk,
                        std::chrono::milliseconds(impl_->opt_.write_slowdown_delay_ms), backlog_below);
                }
                if (impl_->shutdown_.load(std::memory_order_acquire))
                    return Status::IOError("database is shutting down");
                if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
                    return Status::IOError("WAL/MemTable write path failed; reopen for recovery");
                if (impl_->versions_.CommitStateUncertain())
                    return Status::IOError("database commit state is uncertain; reopen database");
                if (impl_->bg_error_.load(std::memory_order_acquire))
                    return Status::IOError("background maintenance failed; reopen for recovery");
            }
        }
        if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
            return Status::IOError("WAL/MemTable write path failed; reopen for recovery");
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        if (impl_->bg_error_.load(std::memory_order_acquire))
            return Status::IOError("background maintenance failed; reopen for recovery");
        return Status::OK();
    }

    // 功能: memtable 轮转：旧表封存进 immutable 队列（连同其 WAL 代际与
    //       last_sequence），创建新 WAL + 新空 memtable 并原子切换。
    // 参数: 无。返回: OK；空表无事可做也返回 OK；kBusy 表示期间已有别的
    //       线程完成轮转（本线程建的空 WAL 代际保留供恢复续写）；IO 错误则回滚。
    // 线程安全: 见下方 P1-6 锁协议；可由写者或后台 flush 线程并发调用，
    //       impl_->rotate_mu_（异步模式）或 impl_->write_mu_ 独占（同步模式）保证串行。
    Status DB::RotateMemtable() {
        if (impl_->versions_.CommitStateUncertain())
            return Status::IOError("reopen required: MANIFEST commit state is uncertain");
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
            return Status::IOError("refusing memtable rotation after WAL/write-path failure; reopen for recovery");
        // P1-6：async_rotation_io 开启时，把「创建新 WAL + SyncDir」这段纯 I/O
        // 移出 impl_->write_mu_ 独占区，其它写者不必陪着等目录同步。
        //
        // ★ 关键约束：替换 impl_->mutable_mem_ / impl_->wal_ 的那一小段仍然必须持 impl_->write_mu_
        // 独占。SkipList 的快路径 Add 不持 impl_->memtable_mu_，只靠「轮转期间没有写者」
        // 这一条保证安全；若连切换都不独占，写者会与 shared_ptr 赋值竞争。
        //
        // impl_->rotate_mu_ 保证同一时刻只有一个线程在做轮转 I/O，避免 N 个写者
        // 各自建一个 WAL 再互相作废（浪费文件号 + 目录里堆垃圾文件）。
        // 等 impl_->rotate_mu_ 时并不持有 impl_->write_mu_，所以写入仍可继续。
        // 开关分派: 异步模式（默认 async_rotation_io=true）先拿 impl_->rotate_mu_
        // （只串行化轮转者，不挡写者）；同步模式直接拿 impl_->write_mu_ 独占，
        // 整个轮转期间写入暂停。
        // defer_lock 让两把锁按模式各取所需，避免无谓加锁。
        std::unique_lock rotate_serial_lk(impl_->rotate_mu_, std::defer_lock);
        std::unique_lock write_lk(impl_->write_mu_, std::defer_lock);
        {
            ScopedDurationRecorder lock_timer(impl_->stats_.rotation_lock_wait,
                impl_->opt_.collect_write_path_stats);
            if (impl_->opt_.async_rotation_io) rotate_serial_lk.lock();
            else write_lk.lock();
        }
        if (impl_->versions_.CommitStateUncertain())
            return Status::IOError("database commit state is uncertain; reopen database");
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");

        // 快照段: 短暂持 impl_->memtable_mu_ 记下旧表指针、采样序号与旧 WAL 代际。
        // old 用于稍后复核（指针没变才提交本次轮转）。这里的序号只给新 WAL
        // 一个不低于现状的起始号；封存水位与最终发号在独占 impl_->write_mu_ 之后
        // 再读 impl_->seq_——异步 SyncDir 窗口里写者还会继续往旧 WAL 发号。
        std::shared_ptr<MemTable> old;
        uint64_t last_sequence = 0;
        uint64_t old_log_number = 0;
        {
            std::unique_lock lk(impl_->memtable_mu_, std::defer_lock);
            {
                ScopedDurationRecorder memtable_wait(impl_->stats_.rotation_memtable_lock_wait,
                    impl_->opt_.collect_write_path_stats);
                lk.lock();
            }
            // B17b-i: 判空必须同时看 meta 区域。Size() 只计点记录；仅含
            // DeleteRange/Merge 元数据的 memtable 若被当作空表跳过轮转，
            // Flush() 会静默无事可做——tombstone 永不固化到 SST、对应 WAL
            // 代际无法退役，检查点（只固化 MANIFEST/SST）还会丢失范围删除。
            // meta_mu_ 是 MemTable 内部叶子锁（临界区无回调），在
            // memtable_mu_ 内获取与写路径嵌套顺序一致，无死锁风险。
            if (!impl_->mutable_mem_ ||
                (impl_->mutable_mem_->Size() == 0 && !impl_->mutable_mem_->HasMeta()))
                return Status::OK();
            old = impl_->mutable_mem_;
            last_sequence = impl_->seq_.load(std::memory_order_acquire);
            old_log_number = impl_->mutable_log_number_;
        }

        if (last_sequence > kMaxAssignableSequenceNumber)
            return Status::Corruption("sequence number space exhausted");
        // 取新文件号（WAL 与 SST 共用同一号码空间）；只持 impl_->file_number_mu_
        // 这一把小锁，不阻塞其它路径。
        uint64_t new_log_number = 0;
        Status st;
        {
            std::unique_lock number_lock(impl_->file_number_mu_, std::defer_lock);
            {
                ScopedDurationRecorder number_wait(impl_->stats_.rotation_file_number_lock_wait,
                    impl_->opt_.collect_write_path_stats);
                number_lock.lock();
            }
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            st = impl_->versions_.NewFileNumber(&new_log_number);
        }
        if (!st.ok()) return st;

        // 先持久化空 segment 0 与目录项，再提交 generation 创建事件；
        // 只有 MANIFEST 提交后才启动 WAL 的预建/Sync 回调，保证回调能验证代际。
        std::unique_ptr<WAL> new_wal;
        {
            ScopedDurationRecorder prepare_timer(impl_->stats_.rotation_prepare,
                impl_->opt_.collect_write_path_stats);
            st = impl_->CreateTrackedWalGeneration(new_log_number, last_sequence + 1,
                impl_->versions_.WalLegacyMaxGeneration(), false, &new_wal);
        }
        if (!st.ok()) return st;

        {
            // 本阶段包含发布前独占锁等待、旧 WAL 退役、新 MemTable 准备与
            // 活动 WAL/读视图切换；与 rotation_prepare 为前后串行阶段。
            ScopedDurationRecorder commit_timer(impl_->stats_.rotation_commit,
                impl_->opt_.collect_write_path_stats);
            // 异步路径在此刻才取独占锁：I/O 已经做完，临界区只剩指针替换。
            if (impl_->opt_.async_rotation_io) {
                ScopedDurationRecorder exclusive_wait(impl_->stats_.rotation_write_lock_wait,
                    impl_->opt_.collect_write_path_stats);
                write_lk.lock();
            }
            if (impl_->memtable_apply_failed_.load(std::memory_order_acquire)) {
                // 保留整个未提交的空 WAL 代际，避免仅删除段 0 后留下段号空洞。
                new_wal.reset();
                return Status::IOError(
                    "refusing memtable rotation after partial WAL batch apply; reopen for recovery");
            }
            std::unique_lock lk(impl_->memtable_mu_, std::defer_lock);
            {
                ScopedDurationRecorder memtable_wait(impl_->stats_.rotation_memtable_lock_wait,
                    impl_->opt_.collect_write_path_stats);
                lk.lock();
            }
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire)) {
                // 该 WAL 尚未发布给写者；保留完整空代际，避免产生缺段目录。
                new_wal.reset();
                return Status::IOError("reopen required");
            }
            // 防御性复核: 快照到替换之间旧表指针若已变化则放弃本次返回
            // kBusy（正常协议下 impl_->rotate_mu_/独占锁已排除并发轮转，此分支
            // 是不变量守护）。新建的空 WAL 文件留在目录中，下次打开会被
            // 当作完整空代际重放，无害；预算模式下可能还包含连续的预建空段。
            if (impl_->mutable_mem_ != old)
                return Status(Code::kBusy, "memtable changed during rotation");
            // 关键: 以下替换段必须在 impl_->write_mu_ 独占 + impl_->memtable_mu_ 内完成：
            // 旧表封存（带旧 WAL 代际与 last_sequence，flush 据此推进
            // log_number）、原子镜像同步、指针切换、发布新读视图，四者
            // 对外必须表现为一个原子步骤。
            // C2: 记录入队时刻（flush 弹出时累计「入队→发布」延迟）。
            // 独占 impl_->write_mu_ 之后在途 Put 已全部结束。异步轮转把 SyncDir
            // 移出独占区，窗口内写者仍往旧 WAL 发号，impl_->seq_ 会超过轮转开始时
            // 的采样值。封存水位与新 WAL 的下一序号必须用此刻的 impl_->seq_，否则
            // 新旧代际序号重叠：活读会让较新源里的旧序号盖住更新的值，崩溃
            // 重放会因序号回退拒开整库。
            const uint64_t sealed_sequence = impl_->seq_.load(std::memory_order_acquire);
            if (sealed_sequence > kMaxAssignableSequenceNumber)
                return Status::Corruption("sequence number space exhausted");
            new_wal->SetNextSequence(sealed_sequence + 1);

            // 在改动活动 memtable/WAL 状态之前，先准备好所有可能分配的对象。
            // 若视图构造或 RCU 退役预约失败，旧 mutable 表与活动 WAL 保持不动。
            std::shared_ptr<MemTable> next_mutable;
            std::vector<std::shared_ptr<MemTable>> next_immutables;
            decltype(impl_->wal_->GetWriteStats()) old_wal_stats{};
            bool old_wal_sync_stopped = false;
            try {
                next_mutable = std::make_shared<MemTable>(impl_->opt_.memtable_type,
                    MemTable::ComputeOptimalShards(impl_->opt_));
                impl_->immutable_mems_.reserve(impl_->immutable_mems_.size() + 1);
                next_immutables.reserve(impl_->immutable_mems_.size() + 1);
                for (const auto& immutable : impl_->immutable_mems_)
                    next_immutables.push_back(immutable.memtable);
                next_immutables.push_back(old);
                // 在发布新视图之前退役旧 WAL 代际：RetireGeneration 关闸排空、
                // 最终同步并深度校验 new_wal（Q3 收敛后的唯一退役入口）；
                // 析构函数无法把失败的最终 Sync 传给 DB。
                if (impl_->wal_) {
                    old_wal_sync_stopped = true;
                    uint64_t retired_generation = 0;
                    st = impl_->wal_->RetireGeneration(&new_wal, &retired_generation);
                    if (!st.ok()) {
                        if (impl_->opt_.collect_write_path_stats)
                            old_wal_stats = impl_->wal_->GetWriteStats();
                        impl_->superversion_publish_failed_.store(
                            true, std::memory_order_release);
                        impl_->memtable_cv_.notify_all();
                        impl_->background_cv_.notify_all();
                        {
                            std::lock_guard lk(impl_->watermark_mu_);
                            impl_->ryw_cv_.notify_all();
                        }
                        new_wal.reset();
                        return st;
                    }
                    // RetireGeneration 已关闭旧 WAL admission 并等待最终 descriptor fence；
                    // 此后不会再发布该代际的 ordinal，可以回收 worker 的连续性记账。
                    impl_->manifest_worker_.ForgetDrainedGeneration(retired_generation);
                }
                if (impl_->opt_.collect_write_path_stats && impl_->wal_)
                    old_wal_stats = impl_->wal_->GetWriteStats();

                // 先发布完整的未来读视图。读者可能立即观察到它；写者与维护
                // 则被 write_mu_/memtable_mu_ 锁排除，直到下方无异常的状态提交。
                InstallSuperVersionLocked(next_mutable, next_immutables);
            }
            catch (const std::exception& e) {
                if (old_wal_sync_stopped) {
                    impl_->superversion_publish_failed_.store(true, std::memory_order_release);
                    impl_->memtable_cv_.notify_all();
                    impl_->background_cv_.notify_all();
                    {
                        std::lock_guard lk(impl_->watermark_mu_);
                        impl_->ryw_cv_.notify_all();
                    }
                }
                // Stage 失败时同样保留整个空 WAL 代际；仅删除基础文件会让
                // 后台预建的段 1..N 变成缺段代际，导致下次 DB::Open 拒绝恢复。
                new_wal.reset();
                std::fprintf(stderr, "[lsm] stage memtable rotation view failed: %s\n", e.what());
                return Status(Code::kIOError);
            }
            catch (...) {
                if (old_wal_sync_stopped) {
                    impl_->superversion_publish_failed_.store(true, std::memory_order_release);
                    impl_->memtable_cv_.notify_all();
                    impl_->background_cv_.notify_all();
                    {
                        std::lock_guard lk(impl_->watermark_mu_);
                        impl_->ryw_cv_.notify_all();
                    }
                }
                new_wal.reset();
                return Status(Code::kIOError);
            }

            // 此点以下不允许分配：队列容量与下一个 mutable 表已在上方准备好；
            // shared_ptr/unique_ptr 移动与标量/原子更新构成提交区。
            impl_->immutable_mems_.push_back({ old, old_log_number, sealed_sequence,
                impl_->opt_.collect_write_path_stats ? SteadyNowMs() : 0 });
            impl_->immutable_count_.store(impl_->immutable_mems_.size(), std::memory_order_release);
            impl_->immutable_bytes_.fetch_add(old->Bytes(), std::memory_order_release);
            size_t queue_size = impl_->immutable_mems_.size();
            size_t peak = impl_->stats_.immutable_memtables_peak.load(std::memory_order_relaxed);
            while (peak < queue_size && !impl_->stats_.immutable_memtables_peak.compare_exchange_weak(
                peak, queue_size, std::memory_order_relaxed)) {
            }
            // 在视图发布之后，转移预采样的旧 WAL 统计，
            // 不调用任何可能抛异常的操作。
            if (impl_->opt_.collect_write_path_stats && impl_->wal_) {
                impl_->stats_.wal_mutex_wait_ns.fetch_add(old_wal_stats.mutex_wait_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_queue_wait_ns.fetch_add(old_wal_stats.queue_wait_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_ticket_wait_ns.fetch_add(old_wal_stats.ticket_wait_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_cas_completion_wait_ns.fetch_add(
                    old_wal_stats.cas_completion_wait_ns, std::memory_order_relaxed);
                impl_->stats_.wal_group_commit_wait.Merge(old_wal_stats.group_commit_wait);
                impl_->stats_.wal_cas_batch_wait.Merge(old_wal_stats.cas_batch_wait);
                impl_->stats_.wal_cas_hole_wait.Merge(old_wal_stats.cas_hole_wait);
                impl_->stats_.wal_cas_hole_wait_timeouts.fetch_add(old_wal_stats.cas_hole_wait_timeouts, std::memory_order_relaxed);
                impl_->stats_.wal_cas_hole_wait_wakeups.fetch_add(old_wal_stats.cas_hole_wait_wakeups, std::memory_order_relaxed);
                impl_->stats_.wal_cas_node_acquire.Merge(old_wal_stats.cas_node_acquire);
                impl_->stats_.wal_cas_node_recycle.Merge(old_wal_stats.cas_node_recycle);
                impl_->stats_.wal_cas_enqueue_reserve.Merge(old_wal_stats.cas_enqueue_reserve);
                impl_->stats_.wal_cas_enqueue_link.Merge(old_wal_stats.cas_enqueue_link);
                impl_->stats_.wal_cas_queue_drain.Merge(old_wal_stats.cas_queue_drain);
                impl_->stats_.wal_cas_batch_assemble.Merge(old_wal_stats.cas_batch_assemble);
                impl_->stats_.wal_io_mutex_wait.Merge(old_wal_stats.io_mutex_wait);
                impl_->stats_.wal_batch_buffer_build.Merge(old_wal_stats.batch_buffer_build);
                impl_->stats_.wal_prepare_write.Merge(old_wal_stats.prepare_write);
                impl_->stats_.wal_durable_boundary.Merge(old_wal_stats.durable_boundary);
                impl_->stats_.wal_cas_pool_hits.fetch_add(old_wal_stats.cas_pool_hits, std::memory_order_relaxed);
                impl_->stats_.wal_cas_pool_misses.fetch_add(old_wal_stats.cas_pool_misses, std::memory_order_relaxed);
                impl_->stats_.wal_cas_queue_reserve_retries.fetch_add(old_wal_stats.cas_queue_reserve_retries, std::memory_order_relaxed);
                impl_->stats_.wal_cas_leader_contention.fetch_add(old_wal_stats.cas_leader_contention, std::memory_order_relaxed);
                impl_->stats_.wal_cas_batch_adaptive_skips.fetch_add(old_wal_stats.cas_batch_adaptive_skips, std::memory_order_relaxed);
                impl_->stats_.wal_cas_completion_spin_iterations.fetch_add(old_wal_stats.cas_completion_spin_iterations, std::memory_order_relaxed);
                impl_->stats_.wal_cas_completion_yields.fetch_add(old_wal_stats.cas_completion_yields, std::memory_order_relaxed);
                impl_->stats_.wal_append_io_ns.fetch_add(old_wal_stats.append_io_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_flush_to_os_ns.fetch_add(old_wal_stats.flush_to_os_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_sync_ns.fetch_add(old_wal_stats.sync_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_append_io_calls.fetch_add(old_wal_stats.append_io_calls,
                    std::memory_order_relaxed);
                impl_->stats_.wal_flush_to_os_calls.fetch_add(old_wal_stats.flush_to_os_calls,
                    std::memory_order_relaxed);
                impl_->stats_.wal_sync_calls.fetch_add(old_wal_stats.sync_calls,
                    std::memory_order_relaxed);
                impl_->stats_.wal_encode.Merge(old_wal_stats.encoding);
                impl_->stats_.wal_metadata_commit.Merge(old_wal_stats.metadata_commit);
                impl_->stats_.wal_batches.fetch_add(old_wal_stats.batches,
                    std::memory_order_relaxed);
                impl_->stats_.wal_records.fetch_add(old_wal_stats.records,
                    std::memory_order_relaxed);
                for (int i = 0; i < 9; ++i)
                    impl_->stats_.wal_batch_hist[i].fetch_add(
                        old_wal_stats.batch_size_hist[i], std::memory_order_relaxed);
            }
            impl_->mutable_mem_ = std::move(next_mutable);
            impl_->mutable_log_number_ = new_log_number;
            impl_->current_wal_number_ = new_log_number;
            impl_->wal_ = std::move(new_wal);
            // 暂存的 SuperVersion 已是 current；在任一锁释放之前，
            // 活动 DB 指针已与之匹配。
        }
        // 唤醒背压等待者重新评估（注意: 轮转使队列变长，等待者可能继续等，
        // 真正放行靠 flush 弹出后的 notify）。
        impl_->memtable_cv_.notify_all();
        return Status::OK();
    }

    // 功能: 删除代际号 < minimum_log_number 的旧 WAL（其数据已固化进 SST）。
    // 参数: minimum_log_number MANIFEST 当前记录的最小需重放代际；0 表示
    //       仍依赖旧版 wal.log，不能删任何文件，直接返回。
    // 线程安全: 由 flush 提交路径串行调用（impl_->flush_mu_ 保护）。
    // 注意: 旧版 "wal.log" 仅在 minimum_log != 0（已切换到代际制）时删除；
    //       NotFound 视为已删成功（幂等），其它错误上抛。
    // PL-D6: 发生过删除后必须 SyncDir 固化目录项——否则掉电可能让已删
    //       WAL 复活。此时 MANIFEST 已把该代际标 obsolete，恢复会跳过它
    //       （正确性不受影响），但"删除已持久化"的运维预期不成立。同步
    //       失败按既有清理失败口径上抛（调用方报错，重开幂等重试）。
    Status DB::CleanupObsoleteWals(uint64_t minimum_log_number) {
        if (minimum_log_number == 0) return Status::OK();
        std::vector<std::string> children;
        Status st = FileSystem::Default()->GetChildren(impl_->opt_.db_path, &children);
        if (!st.ok()) return st;
        bool deleted_any = false;
        // 循环意图: 遍历目录，删旧代际 WAL；>= 阈值的跳过（仍需重放）。
        for (const auto& child : children) {
            if (child == "wal.log") {
                st = FileSystem::Default()->DeleteFile(impl_->opt_.db_path + "/" + child);
            } else {
                uint64_t generation = 0;
                if (!ParseWalGeneration(child, &generation) ||
                    generation >= minimum_log_number)
                    continue;
                st = FileSystem::Default()->DeleteFile(impl_->opt_.db_path + "/" + child);
            }
            if (!st.ok() && !st.IsNotFound()) return st;
            deleted_any = true;
        }
        if (deleted_any) {
            st = FileSystem::Default()->SyncDir(impl_->opt_.db_path);
            if (!st.ok()) return st;
        }
        return Status::OK();
    }

    // P1-4：把一个 immutable 构建成 SST 并打开 reader。这一段不碰任何共享状态，
    // 因此可以在 impl_->memtable_mu_ / impl_->flush_mu_ 之外并行执行。
    // 成功时回填 smallest/largest/size；失败时删除半成品文件。
    // 功能: 遍历 immutable memtable（已按 internal_key 排序）→ TableBuilder
    //       顺序写 SST → Finish → SyncDir 固化目录项 → 打开 TableReader。
    // 参数: pending 待刷的封存表；path 输出文件路径；file_number 文件号
    //       （此处仅透传，未参与逻辑）；smallest/largest 出参内部键边界；
    //       size 出参文件字节数；reader_out 出参已打开的读句柄。
    // 返回: OK 或 IO 错误（失败已自行清理半成品）。
    // 线程安全: 可多实例并行（P1-4 并行 flush 的构建阶段）；immutable 表
    //       只读，builder/reader 均为局部对象。
    // 注意: L0 构建用 TableBuildOptions(0)——bloom bits 按 L0 档位取值。
    Status DB::BuildImmutableSst(const ImmutableMemTable& pending,
        const std::string& path, uint64_t file_number,
        std::string* smallest, std::string* largest, uint64_t* size,
        std::shared_ptr<TableReader>* reader_out,
        bool defer_sync, std::unique_ptr<TableBuilder>* builder_out) {
        // 纯观测计时，不参与写入、持久化或调度决策。
        ScopedLatencyTimer flush_build_latency_timer(impl_->stats_.flush_build_latency,
            impl_->opt_.collect_write_path_stats);
        const Options build_opt = TableBuildOptions(0);
        std::unique_ptr<TableBuilder> builder;
        {
            ScopedDurationRecorder builder_open_timer(impl_->stats_.flush_builder_open,
                impl_->opt_.collect_write_path_stats);
            builder = std::make_unique<TableBuilder>(path, build_opt);
        }
        builder->SetRateLimiter(&impl_->rate_limiter_);   // C.2 后台写限速（0=不限）
        auto cleanup_output = [&] {
            builder.reset();
            Status cleanup = FileSystem::Default()->DeleteFile(path);
            if (!cleanup.ok() && !cleanup.IsNotFound())
                std::fprintf(stderr, "[lsm] failed to remove incomplete SST: %s\n",
                    cleanup.ToString().c_str());
        };
        {
        ScopedDurationRecorder flush_iterate_add_timer(impl_->stats_.flush_iterate_add,
            impl_->opt_.collect_write_path_stats);
        bool first = true;
        auto it = pending.memtable->NewIterator();
        // 循环意图: 按 internal_key 升序（user_key 升序、seq 降序）全量
        // 顺序写入 SST；首键记 smallest、末键记 largest；终止于迭代器耗尽。
        while (it.Valid()) {
            Slice key = it.Key();
            Slice value = it.Value();
            if (first) { smallest->assign(key.data(), key.size()); first = false; }
            largest->assign(key.data(), key.size());
            builder->Add(key, value);
            it.Next();
        }
        // 将 memtable meta 区域的数据写入 SST meta block
        // range tombstone 按 begin_key 升序，merge operand 按 user_key 升序
        if (pending.memtable->HasMeta()) {
            std::vector<RangeTombstone> rts;
            std::vector<MergeOperand> mos;
            pending.memtable->GetMetaForFlush(&rts, &mos);
            // 仅含 meta 的 SST 仍需在 Version 元数据中有 user-key 区间。
            auto include_meta_key = [&](const std::string& key) {
                const std::string low = MakeInternalKey(
                    key, kMaxSequenceNumber, ValueType::kValue);
                const std::string high = MakeInternalKey(
                    key, 0, ValueType::kDeletion);
                if (first) {
                    *smallest = low;
                    *largest = high;
                    first = false;
                }
                else {
                    if (CompareUserKeys(UserKeyOf(Slice(*smallest)), Slice(key)) > 0)
                        *smallest = low;
                    if (CompareUserKeys(UserKeyOf(Slice(*largest)), Slice(key)) < 0)
                        *largest = high;
                }
            };
            for (const auto& rt : rts) {
                include_meta_key(rt.begin_key);
                include_meta_key(rt.end_key);
            }
            for (const auto& mo : mos)
                include_meta_key(mo.user_key);

            // range tombstone 按 begin_key 升序写入
            std::sort(rts.begin(), rts.end(),
                [](const RangeTombstone& a, const RangeTombstone& b) {
                    return a.begin_key < b.begin_key;
                });
            for (const auto& rt : rts)
                builder->AddRangeTombstone(rt.begin_key, rt.end_key, rt.seq);
            // merge operand 按 user_key 升序 → seq 降序写入
            std::sort(mos.begin(), mos.end(),
                [](const MergeOperand& a, const MergeOperand& b) {
                    if (a.user_key != b.user_key) return a.user_key < b.user_key;
                    return a.seq > b.seq;
                });
            for (const auto& mo : mos)
                builder->AddMergeOperand(mo.user_key, mo.operand, mo.seq);
        }
        }
        // 三个错误分支统一走 cleanup_output：收尾失败 / SyncDir 失败 /
        // reader 打开失败都删半成品，绝不把不完整文件留给提交阶段。
        // defer_sync: 内容收尾后把设备落盘推迟给调用方（批量集中同步）；
        // 默认路径 Finish 立即落盘，与历史行为逐字节一致。
        Status st;
        {
            // FinishUnsynced 只覆盖数据块、过滤器、索引、Footer 与 meta 的内容收尾；
            // 设备 Sync 在下一个独立阶段执行，避免把文件同步延迟混进构建耗时。
            ScopedDurationRecorder flush_finish_timer(impl_->stats_.flush_finish,
                impl_->opt_.collect_write_path_stats);
            st = builder->FinishUnsynced();
        }
        if (st.ok() && !defer_sync) {
            ScopedDurationRecorder flush_file_sync_timer(impl_->stats_.flush_file_sync,
                impl_->opt_.collect_write_path_stats);
            st = builder->SyncAndClose();
        }
        if (!st.ok()) { cleanup_output(); return st; }
        {
            ScopedDurationRecorder flush_dir_sync_timer(impl_->stats_.flush_directory_sync,
                impl_->opt_.collect_write_path_stats);
            st = FileSystem::Default()->SyncDir(impl_->opt_.db_path);
        }
        if (!st.ok()) { cleanup_output(); return st; }
        std::shared_ptr<TableReader> reader;
        {
            ScopedDurationRecorder flush_reader_timer(impl_->stats_.flush_reader_open,
                impl_->opt_.collect_write_path_stats);
            reader = TableReader::Open(path, impl_->block_cache_, impl_->opt_.use_mmap_reads,
                impl_->opt_.use_direct_io_reads);
        }
        if (!reader) {
            cleanup_output();
            return Status::IOError("cannot open flushed SST: " + path);
        }
        *size = builder->ApproxSize();
        *reader_out = std::move(reader);
        if (defer_sync && builder_out) *builder_out = std::move(builder);
        (void)file_number;
        return Status::OK();
    }

    // 功能: 串行 flush 一个队首 immutable：构建 SST → LogAndApply 提交
    //       VersionEdit → 弹出队列 → 清理旧 WAL → 触发 compaction。
    // 原理: 默认路径（flush_threads=1）。只能刷队首：VersionEdit 的
    //       last_sequence/log_number 必须单调递增，MANIFEST 回放依赖提交顺序。
    // 返回: OK（含队列已空的无事可做）；构建/提交失败上抛由调用方重试。
    // 线程安全: 调用方持 impl_->flush_mu_；快照与构建在队列锁外执行。
    //       LogAndApply + immutable 队首移除 + SuperVersion 发布持 impl_->memtable_mu_
    //       作为一个读视图事务，阻止 compaction 在提交/退队中间发布重复数据视图。
    Status DB::FlushOldestImmutable() {
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        if (impl_->versions_.CommitStateUncertain())
            return Status::IOError("database commit state is uncertain; reopen database");
        // 快照段: 取队首及其"下一个代际"——本表刷完后，仍需重放的最小 WAL
        // 就是队列中下一张表的代际（队列空了则是当前活动代际）。
        ImmutableMemTable pending;
        uint64_t next_log_number = 0;
        {
            std::lock_guard lk(impl_->memtable_mu_);
            if (impl_->immutable_mems_.empty()) return Status::OK();
            pending = impl_->immutable_mems_.front();
            next_log_number = impl_->immutable_mems_.size() > 1
                ? impl_->immutable_mems_[1].minimum_log_number : impl_->mutable_log_number_;
        }
        ScopedLatencyTimer flush_latency_timer(impl_->stats_.flush_latency,
            impl_->opt_.collect_write_path_stats);

        uint64_t file_number = 0;
        Status st;
        {
            std::lock_guard number_lock(impl_->file_number_mu_);
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            st = impl_->versions_.NewFileNumber(&file_number);
        }
        if (!st.ok()) return st;
        const std::string path = impl_->opt_.db_path + "/" + std::to_string(file_number) + ".sst";
        std::string smallest, largest;
        uint64_t sst_size = 0;
        std::shared_ptr<TableReader> reader;
        st = BuildImmutableSst(pending, path, file_number,
            &smallest, &largest, &sst_size, &reader);
        if (!st.ok()) return st;

        // 提交段: VersionEdit 描述"新增 L0 文件 + 推进 last_sequence/log_number"，
        // LogAndApply 写 MANIFEST 并安装新 Version——这一步必须串行（MANIFEST
        // 顺序性），是 flush 不能整体并行的根本原因。
        VersionEdit edit;
        // C3 tag6：本表末序号随文件元数据持久化（L0 最老 N 选取用）。
        edit.AddFile(0, file_number, smallest, largest, sst_size, pending.last_sequence);
        edit.SetLastSequence(pending.last_sequence);
        edit.SetLogNumber(next_log_number);
        bool version_committed = false;
        {
            // 将持久化的 VersionEdit 与对应 immutable 队列迁移及 SuperVersion
            // 发布串行化。若 compaction 在 LogAndApply 与队列移除之间发布，
            // 同一批数据可能同时出现在新 SST Version 与仍排队的 immutable 视图中
            // （Merge operand 将被应用两次）。
            std::lock_guard lk(impl_->memtable_mu_);
            if (impl_->immutable_mems_.empty() ||
                impl_->immutable_mems_.front().memtable != pending.memtable)
                return Status::Corruption("immutable flush queue changed unexpectedly");

            // 让 segment/Sync 回调与 replay-floor 前进保持有序。
            std::lock_guard<std::mutex> metadata_lock(impl_->wal_metadata_mu_);
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                st = Status::IOError("reopen required");
            else {
                st = impl_->AddWalObsoleteGenerations(&edit, next_log_number);
                if (st.ok()) {
                    ScopedDurationRecorder manifest_timer(impl_->stats_.flush_manifest_commit,
                        impl_->opt_.collect_write_path_stats);
                    st = impl_->versions_.LogAndApply(&edit, { reader });
                }
            }
            if (st.ok()) {
                version_committed = true;
                if (impl_->opt_.collect_write_path_stats && pending.enqueued_ms > 0) {
                    const int64_t delta_ms = SteadyNowMs() - pending.enqueued_ms;
                    if (delta_ms > 0)
                        impl_->stats_.immutable_publish_ns.fetch_add(
                            static_cast<uint64_t>(delta_ms) * 1000000ull,
                            std::memory_order_relaxed);
                }
                {
                    ScopedDurationRecorder publish_timer(impl_->stats_.flush_publish,
                        impl_->opt_.collect_write_path_stats);
                    impl_->immutable_mems_.erase(impl_->immutable_mems_.begin());
                    impl_->immutable_count_.store(impl_->immutable_mems_.size(), std::memory_order_release);
                    impl_->immutable_bytes_.fetch_sub(pending.memtable->Bytes(), std::memory_order_release);
                    if (!PublishSuperVersionLocked())
                        st = Status::IOError("reopen required");
                }
            }
        }
        if (!st.ok()) {
            // 仅当 VersionEdit 尚未提交时才删除 SST；发布失败时 MANIFEST
            // 已引用该文件，必须保留给当前读视图/重启恢复使用。
            if (!version_committed && !impl_->versions_.CommitStateUncertain()) {
                Status cleanup = FileSystem::Default()->DeleteFile(path);
                if (!cleanup.ok() && !cleanup.IsNotFound())
                    std::fprintf(stderr, "[lsm] failed to remove uncommitted SST: %s\n",
                        cleanup.ToString().c_str());
            }
            return st;
        }
        // 队列变短，唤醒 stop/slowdown 中的写者。
        impl_->memtable_cv_.notify_all();
        impl_->stats_.flushes.fetch_add(1, std::memory_order_relaxed);
        impl_->stats_.flush_bytes.fetch_add(sst_size, std::memory_order_relaxed);
        // 本表数据已固化，其对应旧 WAL 可删；再触发 compaction 消化新 L0。
        {
            ScopedDurationRecorder reclaim_timer(impl_->stats_.flush_reclaim,
                impl_->opt_.collect_write_path_stats);
            st = CleanupObsoleteWals(next_log_number);
        }
        if (!st.ok()) return st;
        ScheduleCompaction();
        return Status::OK();
    }

    // ============================================================================
    // P1-4：并行 flush
    //
    // 构建 SST（遍历 memtable + 写文件 + SyncDir + 打开 reader）是纯计算与 I/O，
    // 不触碰共享状态，可以并行。提交必须串行且按队列顺序：
    //   - VersionEdit 的 last_sequence / log_number 必须单调，
    //   - impl_->immutable_mems_ 只能从队首弹出，否则 WAL 代际会回退、清理会误删。
    // 因此这里「先并行建好一批，再按原顺序逐个提交」。
    // 任一构建失败即整批放弃提交，已建好的文件删除，回到串行重试路径。
    // ============================================================================
    // 参数: max_builders 本批最多构建几个（= parallel_flush_builders）。
    // 返回: OK 或首个失败状态。线程安全: 调用方持 impl_->flush_mu_；构建阶段临时
    //       线程只写各自 Job 字段；提交阶段在本线程串行执行。
    // 注意: parallel_flush_builders>1 即选用；构建并行度受 flush_threads 上限
    //       约束（默认 1 = 本线程串行构建，只做批收尾、不抢 CPU）。
    //       adaptive=true（parallel_flush_builders<0）：就绪即落盘——逐张
    //       SyncAndClose+提交+弹队首，不等待批内其他表构建完成。每张表的
    //       MANIFEST 提交、队首移除和视图发布均在 memtable_mu_ 下原子衔接。
    Status DB::FlushImmutablesParallel(size_t max_builders, bool adaptive) {
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        // Job: 一个待刷表的完整工单——输入快照 + 预分配文件号 + 构建产物。
        struct Job {
            ImmutableMemTable pending;
            uint64_t next_log_number = 0;
            uint64_t file_number = 0;
            std::string path;
            std::string smallest, largest;
            uint64_t size = 0;
            std::shared_ptr<TableReader> reader;
            Status build_status;
            // 设备落盘推迟的构建器（提交前集中 SyncAndClose 用）。
            std::unique_ptr<TableBuilder> builder;
        };

        // 快照段: 一次锁内取队首起连续 n 张表；next_log_number 取下一张
        // 表的代际（批内最后一张则取当前活动代际），与串行路径同一规则。
        std::vector<Job> jobs;
        {
            std::lock_guard lk(impl_->memtable_mu_);
            const size_t n = std::min(max_builders, impl_->immutable_mems_.size());
            jobs.reserve(n);
            // 循环意图: 按队列顺序生成工单，顺序即稍后的提交顺序。
            for (size_t i = 0; i < n; ++i) {
                Job j;
                j.pending = impl_->immutable_mems_[i];
                j.next_log_number = (i + 1 < impl_->immutable_mems_.size())
                    ? impl_->immutable_mems_[i + 1].minimum_log_number : impl_->mutable_log_number_;
                jobs.push_back(std::move(j));
            }
        }
        if (jobs.empty()) return Status::OK();
        ScopedLatencyTimer flush_latency_timer(impl_->stats_.flush_latency,
            impl_->opt_.collect_write_path_stats);

        // 文件号一次性按序领取，保证与队列顺序一致。
        {
            std::lock_guard number_lock(impl_->file_number_mu_);
            for (auto& j : jobs) {
                if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                    return Status::IOError("reopen required");
                Status st = impl_->versions_.NewFileNumber(&j.file_number);
                if (!st.ok()) return st;
                j.path = impl_->opt_.db_path + "/" + std::to_string(j.file_number) + ".sst";
            }
        }

        // 构建阶段。每个 Job 只写自己的字段，无共享写入。
        // workers: 实际并行度 = min(工单数, flush_threads)；flush_threads
        // 默认 1，即本线程串行构建——批收尾只摊薄设备落盘、不抢写者 CPU。
        const size_t workers = std::min(jobs.size(),
            static_cast<size_t>((std::max)(1, impl_->opt_.flush_threads)));
        // next_index: 无锁工单游标，fetch_add 领号，各线程互不重复。
        std::atomic<size_t> next_index{ 0 };
        auto build_worker = [&] {
            // 领单循环: 每次原子领一个下标，越界即所有工单已被领完，退出。
            // relaxed 足够——只要求唯一性，不传递数据可见性。
            while (true) {
                const size_t idx = next_index.fetch_add(1, std::memory_order_relaxed);
                if (idx >= jobs.size()) return;
                Job& j = jobs[idx];
                // 异常兜底: 构建线程抛异常不能逃逸（会 terminate），
                // 转成 IOError 记入工单，由提交前检查统一处理。
                try {
                    // defer_sync=true：设备落盘推迟。adaptive 模式下构建完成
                    // 即在本线程立即 SyncAndClose（就绪即落盘，不等批内其他表）；
                    // 非 adaptive 留到提交前集中落盘（同批脏页共享设备 flush）。
                    j.build_status = BuildImmutableSst(j.pending, j.path, j.file_number,
                        &j.smallest, &j.largest, &j.size, &j.reader,
                        /*defer_sync=*/true, &j.builder);
                    if (adaptive && j.build_status.ok() && j.builder) {
                        {
                            ScopedDurationRecorder sync_timer(impl_->stats_.flush_file_sync,
                                impl_->opt_.collect_write_path_stats);
                            j.build_status = j.builder->SyncAndClose();
                        }
                        j.builder.reset();
                    }
                }
                catch (const std::exception& e) {
                    std::fprintf(stderr, "[lsm] parallel flush build exception: %s\n", e.what());
                    j.build_status = Status(Code::kIOError);
                }
                catch (...) {
                    j.build_status = Status(Code::kIOError);
                }
            }
        };
        // 分支: 单工单/单线程直接本线程跑（省线程创建）；否则起 workers-1
        // 个临时线程 + 本线程也参与，join 齐后进入提交阶段。
        // adaptive 且串行（workers<=1）时跳过——「一张一张」在 adaptive 分支里
        // 构建 → 落盘 → 提交交替执行，避免重复构建。
        if (!(adaptive && workers <= 1)) {
            if (workers <= 1) {
                build_worker();
            }
            else {
                std::vector<std::thread> pool;
                try {
                    pool.reserve(workers - 1);
                    for (size_t i = 1; i < workers; ++i)
                        pool.emplace_back(build_worker);
                }
                catch (const std::exception& e) {
                    // 创建线程只是优化，不是正确性要求。已启动的工作者继续运行；
                    // 调用线程在下方帮助排空剩余任务。
                    std::fprintf(stderr,
                        "[lsm] parallel flush worker creation failed; continuing with %zu workers: %s\n",
                        pool.size(), e.what());
                }
                catch (...) {
                    std::fprintf(stderr,
                        "[lsm] parallel flush worker creation failed; continuing inline\n");
                }
                build_worker();
                for (auto& t : pool) {
                    if (t.joinable()) t.join();
                }
            }
        }

        // drop_built_files: 从下标 from 起删除未提交的产物（先 reset reader
        // 与 builder 释放句柄再删文件，Windows 上打开句柄会挡删除）。
        auto drop_built_files = [&](size_t from) {
            for (size_t i = from; i < jobs.size(); ++i) {
                if (jobs[i].path.empty()) continue;
                jobs[i].reader.reset();
                jobs[i].builder.reset();
                Status cleanup = FileSystem::Default()->DeleteFile(jobs[i].path);
                if (!cleanup.ok() && !cleanup.IsNotFound())
                    std::fprintf(stderr, "[lsm] failed to remove uncommitted SST: %s\n",
                        cleanup.ToString().c_str());
            }
        };

        // 构建阶段有失败：不提交任何一个，整批退回串行路径重试。
        for (size_t i = 0; i < jobs.size(); ++i) {
            if (!jobs[i].build_status.ok()) {
                drop_built_files(0);
                return jobs[i].build_status;
            }
        }

        if (adaptive) {
            // ★ 就绪即落盘：flush_threads=1 时退化成「一张一张」——构建 → 落盘
            // → 提交 → 弹队首交替，首表不等待后续表；flush_threads>1 时并行
            // 构建，worker 构建完立即 SyncAndClose（就绪即落盘），join 后主线程
            // 按队列顺序逐张提交。不完整的表留到下次 flush 轮次再处理。
            auto commit_one = [&](Job& j, bool* version_committed) -> Status {
                *version_committed = false;
                VersionEdit edit;
                edit.AddFile(0, j.file_number, j.smallest, j.largest, j.size,
                    j.pending.last_sequence);
                edit.SetLastSequence(j.pending.last_sequence);
                edit.SetLogNumber(j.next_log_number);
                Status st;
                {
                    // 防止 compaction 发布一个同时包含该已提交 SST 与正在退役的
                    // immutable 表的视图。
                    std::lock_guard lk(impl_->memtable_mu_);
                    if (impl_->immutable_mems_.empty() ||
                        impl_->immutable_mems_.front().memtable != j.pending.memtable)
                        return Status::Corruption("immutable flush queue changed unexpectedly");
                    std::lock_guard<std::mutex> metadata_lock(impl_->wal_metadata_mu_);
                    if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                        return Status::IOError("reopen required");
                    st = impl_->AddWalObsoleteGenerations(&edit, j.next_log_number);
                    if (st.ok()) {
                        ScopedDurationRecorder manifest_timer(impl_->stats_.flush_manifest_commit,
                            impl_->opt_.collect_write_path_stats);
                        st = impl_->versions_.LogAndApply(&edit, { j.reader });
                    }
                    if (!st.ok()) return st;
                    *version_committed = true;
                    if (impl_->opt_.collect_write_path_stats && j.pending.enqueued_ms > 0) {
                        const int64_t delta_ms = SteadyNowMs() - j.pending.enqueued_ms;
                        if (delta_ms > 0)
                            impl_->stats_.immutable_publish_ns.fetch_add(
                                static_cast<uint64_t>(delta_ms) * 1000000ull,
                                std::memory_order_relaxed);
                    }
                    {
                        ScopedDurationRecorder publish_timer(impl_->stats_.flush_publish,
                            impl_->opt_.collect_write_path_stats);
                        impl_->immutable_mems_.erase(impl_->immutable_mems_.begin());
                        impl_->immutable_count_.store(impl_->immutable_mems_.size(), std::memory_order_release);
                        impl_->immutable_bytes_.fetch_sub(j.pending.memtable->Bytes(), std::memory_order_release);
                        if (!PublishSuperVersionLocked())
                            return Status::IOError("reopen required");
                    }
                }
                impl_->memtable_cv_.notify_all();
                impl_->stats_.flushes.fetch_add(1, std::memory_order_relaxed);
                impl_->stats_.flush_bytes.fetch_add(j.size, std::memory_order_relaxed);
                {
                    ScopedDurationRecorder reclaim_timer(impl_->stats_.flush_reclaim,
                        impl_->opt_.collect_write_path_stats);
                    return CleanupObsoleteWals(j.next_log_number);
                }
            };

            if (workers <= 1) {
                // 串行：一张一张（构建 → 落盘 → 提交交替），首表不等待后续表。
                for (size_t i = 0; i < jobs.size(); ++i) {
                    Job& j = jobs[i];
                    try {
                        j.build_status = BuildImmutableSst(j.pending, j.path, j.file_number,
                            &j.smallest, &j.largest, &j.size, &j.reader,
                            /*defer_sync=*/true, &j.builder);
                    }
                    catch (const std::exception& e) {
                        std::fprintf(stderr, "[lsm] adaptive flush build exception: %s\n", e.what());
                        j.build_status = Status(Code::kIOError);
                    }
                    catch (...) {
                        j.build_status = Status(Code::kIOError);
                    }
                    if (!j.build_status.ok()) {
                        drop_built_files(i);
                        return j.build_status;
                    }
                    if (j.builder) {
                        Status st;
                        {
                            ScopedDurationRecorder sync_timer(impl_->stats_.flush_file_sync,
                                impl_->opt_.collect_write_path_stats);
                            st = j.builder->SyncAndClose();
                        }
                        j.builder.reset();
                        if (!st.ok()) {
                            // 这个自适应串行循环中更早的任务可能已提交并被 MANIFEST
                            // 引用。保留它们；只有当前任务与所有后续任务仍未提交。
                            if (!impl_->versions_.CommitStateUncertain()) drop_built_files(i);
                            return st;
                        }
                    }
                    bool version_committed = false;
                    Status st = commit_one(j, &version_committed);
                    if (!st.ok()) {
                        if (!impl_->versions_.CommitStateUncertain()) {
                            drop_built_files(version_committed ? i + 1 : i);
                        }
                        return st;
                    }
                }
            }
            else {
                // 并行：worker 已在各自线程构建完即落盘；join 后按序逐张提交。
                for (size_t i = 0; i < jobs.size(); ++i) {
                    Job& j = jobs[i];
                    if (!j.build_status.ok()) {
                        drop_built_files(i);
                        return j.build_status;
                    }
                    bool version_committed = false;
                    Status st = commit_one(j, &version_committed);
                    if (!st.ok()) {
                        if (!impl_->versions_.CommitStateUncertain()) {
                            drop_built_files(version_committed ? i + 1 : i);
                        }
                        return st;
                    }
                }
            }
            ScheduleCompaction();
            return Status::OK();
        }

        // ★ 集中设备落盘（组提交思路搬到 SST）：同批文件紧挨着依次
        // SyncAndClose，让设备/文件系统把同批脏页合并刷写，摊薄单次
        // FlushFileBuffers 的固定成本。全部成功后才允许任何 MANIFEST
        // 登记——持久性顺序与串行路径一致（数据落盘 → 目录项已固化 →
        // 版本日志提交）。任一失败整批放弃，未提交文件删除。
        for (size_t i = 0; i < jobs.size(); ++i) {
            if (jobs[i].builder) {
                Status st;
                {
                    ScopedDurationRecorder sync_timer(impl_->stats_.flush_file_sync,
                        impl_->opt_.collect_write_path_stats);
                    st = jobs[i].builder->SyncAndClose();
                }
                jobs[i].builder.reset();
                if (!st.ok()) {
                    if (!impl_->versions_.CommitStateUncertain()) drop_built_files(0);
                    return st;
                }
            }
        }

        // 按队列顺序串行提交。
        // 关键: 构建可并行（纯计算+独立文件 I/O），提交必须串行且按序——
        // MANIFEST 是追加日志，VersionEdit 的 last_sequence/log_number 必须
        // 单调，乱序提交会让恢复回放得到错误版本。每单提交后立即弹队首、
        // 同步镜像、发布视图、清旧 WAL，与串行路径逐句一致。
        for (size_t i = 0; i < jobs.size(); ++i) {
            Job& j = jobs[i];
            VersionEdit edit;
            bool version_committed = false;
            // C3 tag6：与串行路径同一口径。
            edit.AddFile(0, j.file_number, j.smallest, j.largest, j.size,
                j.pending.last_sequence);
            edit.SetLastSequence(j.pending.last_sequence);
            edit.SetLogNumber(j.next_log_number);
            Status st;
            {
                // 对 compaction 发布而言，VersionSet 提交与 immutable 退役
                // 是一次视图迁移。
                std::lock_guard lk(impl_->memtable_mu_);
                if (impl_->immutable_mems_.empty() ||
                    impl_->immutable_mems_.front().memtable != j.pending.memtable)
                    return Status::Corruption("immutable flush queue changed unexpectedly");
                std::lock_guard<std::mutex> metadata_lock(impl_->wal_metadata_mu_);
                if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                    st = Status::IOError("reopen required");
                else {
                    st = impl_->AddWalObsoleteGenerations(&edit, j.next_log_number);
                    if (st.ok()) {
                        ScopedDurationRecorder manifest_timer(impl_->stats_.flush_manifest_commit,
                            impl_->opt_.collect_write_path_stats);
                        st = impl_->versions_.LogAndApply(&edit, { j.reader });
                    }
                }
                if (st.ok()) version_committed = true;
                if (!st.ok()) {
                    // 保持队列不变；调用方在释放 memtable_mu_ 后应用既有的
                    // 输出清理策略。
                }
                else {
                    if (impl_->opt_.collect_write_path_stats && j.pending.enqueued_ms > 0) {
                        const int64_t delta_ms = SteadyNowMs() - j.pending.enqueued_ms;
                        if (delta_ms > 0)
                            impl_->stats_.immutable_publish_ns.fetch_add(
                                static_cast<uint64_t>(delta_ms) * 1000000ull,
                                std::memory_order_relaxed);
                    }
                    {
                        ScopedDurationRecorder publish_timer(impl_->stats_.flush_publish,
                            impl_->opt_.collect_write_path_stats);
                        impl_->immutable_mems_.erase(impl_->immutable_mems_.begin());
                        impl_->immutable_count_.store(impl_->immutable_mems_.size(), std::memory_order_release);
                        impl_->immutable_bytes_.fetch_sub(j.pending.memtable->Bytes(), std::memory_order_release);
                        if (!PublishSuperVersionLocked())
                            st = Status::IOError("reopen required");
                    }
                }
            }
            if (!st.ok()) {
                // 视图发布失败时当前 SST 已由 MANIFEST 提交，不能删除；
                // 只有未提交工单才可从当前下标起清理。
                if (!version_committed && !impl_->versions_.CommitStateUncertain())
                    drop_built_files(i);
                return st;
            }
            impl_->memtable_cv_.notify_all();
            impl_->stats_.flushes.fetch_add(1, std::memory_order_relaxed);
            impl_->stats_.flush_bytes.fetch_add(j.size, std::memory_order_relaxed);
            {
                ScopedDurationRecorder reclaim_timer(impl_->stats_.flush_reclaim,
                    impl_->opt_.collect_write_path_stats);
                st = CleanupObsoleteWals(j.next_log_number);
            }
            if (!st.ok()) return st;
        }
        ScheduleCompaction();
        return Status::OK();
    }

    // 功能: 请求一次 flush：置 pending 标志唤醒后台巡检 + 直接向线程池投单。
    // 线程安全: 可并发；重复调用由 impl_->flush_inflight_ CAS 去重。
    void DB::ScheduleFlush() {
        impl_->flush_pending_.store(true, std::memory_order_release);
        impl_->background_cv_.notify_one();
        ScheduleFlushWork();
    }

    // 功能: 向 flush 线程池投递一个工作单（带去重与失败退避）。
    // 原理: impl_->flush_inflight_ CAS false→true 保证同一时刻至多一个在途工单，
    //       避免队列里堆积重复任务；工单尾部自查"还有活"再续投，形成
    //       自驱动流水而不依赖巡检周期。
    // 线程安全: 可并发；CAS 失败（已有在途）直接返回，活不会丢——在途
    //       工单结束时会重新检查队列。
    void DB::ScheduleFlushWork() {
        if (impl_->shutdown_.load(std::memory_order_acquire) || !impl_->scheduler_ ||
            impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
            // WR-D6：冻结的维护停止调度；只有成功的前台排空（清除 bg_error_）
            // 或重开才恢复。
            impl_->bg_error_.load(std::memory_order_acquire)) return;
        const int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        // 失败退避分支: 上次 flush 失败后设了重试时间窗（bg_interval_ms，
        // 默认 50ms），窗口内不投单，防止对持续性 IO 错误空转刷屏。
        if (now_ms < impl_->flush_retry_not_before_ms_.load(std::memory_order_acquire)) return;
        bool expected = false;
        if (!impl_->flush_inflight_.compare_exchange_strong(expected, true,
            std::memory_order_acq_rel))
            return;
        bool queued = false;
        try {
            {
                ScopedDurationRecorder submit_timer(impl_->stats_.flush_schedule_submit,
                    impl_->opt_.collect_write_path_stats);
                queued = impl_->scheduler_->ScheduleFlush([this] {
            struct InflightReset {
                std::atomic<bool>& flag;
                bool active = true;
                void Release() noexcept {
                    if (active) {
                        flag.store(false, std::memory_order_release);
                        active = false;
                    }
                }
                ~InflightReset() { Release(); }
            } reset{ impl_->flush_inflight_ };
            bool ok = false;
            try {
                ok = FlushWorkerBody();
            } catch (const std::exception& e) {
                std::fprintf(stderr, "[lsm] flush worker exception: %s\n", e.what());
                // WR-D6：外泄异常可能使 staging 状态只构建了一部分；
                // 与 I/O 失败一样冻结写入。
                impl_->bg_error_.store(true, std::memory_order_release);
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                NotifyBackgroundError(Status(Code::kIOError));
            } catch (...) {
                impl_->bg_error_.store(true, std::memory_order_release);
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                NotifyBackgroundError(Status(Code::kIOError));
            }
            // 工单收尾: 先释放在途标志（让新投单可行），失败或关闭则停链；
            // 否则检查队列/阈值，还有活就自我续投——循环由"没活"终止。
            reset.Release();
            if (!ok || impl_->shutdown_.load(std::memory_order_acquire)) return;
            bool more = false;
            {
                std::lock_guard lk(impl_->memtable_mu_);
                more = !impl_->immutable_mems_.empty() ||
                    (!impl_->memtable_apply_failed_.load(std::memory_order_acquire) &&
                     impl_->mutable_mem_ && (impl_->mutable_mem_->Size() >= impl_->opt_.memtable_entries ||
                        impl_->mutable_mem_->Bytes() >= impl_->opt_.memtable_bytes));
            }
            if (more) ScheduleFlushWork();
                });
            }
        }
        catch (...) {
            impl_->flush_inflight_.store(false, std::memory_order_release);
            std::fprintf(stderr, "[lsm] flush task submission failed; retry on next background tick\n");
            return;
        }
        // 池已关闭或入队失败，回滚在途标志，避免永久卡死后续调度。
        if (!queued) impl_->flush_inflight_.store(false, std::memory_order_release);
    }

    // 功能: flush 线程池里执行的工作体：必要时先轮转，再刷一批 immutable。
    // 返回: true 本轮成功（可续投）；false 失败（进入退避窗口）。
    // 原理: impl_->flush_running_/impl_->compaction_running_ 计数用于统计两池 I/O 重叠
    //       事件（分池设计的收益证据）；RAII Guard 保证异常路径也递减。
    // 线程安全: 池线程调用；impl_->flush_mu_ 串行化实际刷盘段（多 flush 线程时
    //       构建段仍可并行，见 FlushImmutablesParallel）。
    bool DB::FlushWorkerBody() {
        impl_->flush_running_.fetch_add(1, std::memory_order_acq_rel);
        if (impl_->compaction_running_.load(std::memory_order_acquire) > 0)
            impl_->stats_.overlap_events.fetch_add(1, std::memory_order_relaxed);
        struct RunningGuard {
            std::atomic<int>& running;
            ~RunningGuard() { running.fetch_sub(1, std::memory_order_acq_rel); }
        } guard{ impl_->flush_running_ };

        // 后台兜底轮转: 队列空但活动表已超阈值（前台轮转失败被推迟的场景），
        // 由后台补做，避免数据长期滞留内存。
        bool need_rotate = false;
        {
            std::lock_guard lk(impl_->memtable_mu_);
            // C5: 与写路径/巡检同一口径（含 WAL 字节上限）。
            need_rotate = !impl_->memtable_apply_failed_.load(std::memory_order_acquire) &&
                impl_->immutable_mems_.empty() && impl_->mutable_mem_ &&
                (impl_->mutable_mem_->Size() >= impl_->opt_.memtable_entries ||
                    impl_->mutable_mem_->Bytes() >= impl_->opt_.memtable_bytes ||
                    (impl_->opt_.max_wal_bytes > 0 && impl_->wal_ &&
                        impl_->wal_->BytesWritten() >= impl_->opt_.max_wal_bytes));
        }
        if (need_rotate) {
            Status st = RotateMemtable();
            if (!st.ok()) {
                std::fprintf(stderr, "[lsm] background rotation failed: %s\n",
                    st.ToString().c_str());
                // WR-D6：轮转失败属于 flush 流水线；与任何其他后台维护 I/O 失败
                // 一样冻结写入。
                impl_->bg_error_.store(true, std::memory_order_release);
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                NotifyBackgroundError(Status::IOError(
                    "background rotation failed: " + st.ToString()));
                return false;
            }
        }

        // C2: impl_->flush_mu_ 获取等待计时（collect 关闭时零开销）。
        TimedFlushLock flush_lock(impl_->flush_mu_,
            impl_->stats_.flush_mutex_wait_ns, impl_->stats_.flush_mutex_hold_ns,
            impl_->stats_.flush_mutex_wait_latency, impl_->stats_.flush_mutex_hold_latency,
            impl_->opt_.collect_write_path_stats);
        bool has_immutable = false;
        {
            std::lock_guard lk(impl_->memtable_mu_);
            has_immutable = !impl_->immutable_mems_.empty();
        }
        if (!has_immutable) return true;

        const auto flush_started = impl_->opt_.collect_write_path_stats
            ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        // 开关分派（P1-4）: parallel_flush_builders != 1 即走批收尾路径。
        // >0 为固定批大小（全部构建完集中 SyncAndClose）；<0（如 -1）自适应：
        // 就绪即落盘——逐张构建完立即落盘+提交，不等待批内其他表。flush_threads=1
        // 时构建在本线程串行执行（不抢 CPU）。默认 1 走串行单表。
        Status st = (impl_->opt_.parallel_flush_builders != 1)
            ? FlushImmutablesParallel(impl_->opt_.parallel_flush_builders < 0
                ? (std::numeric_limits<size_t>::max)()
                : static_cast<size_t>(impl_->opt_.parallel_flush_builders),
                impl_->opt_.parallel_flush_builders < 0)
            : FlushOldestImmutable();
        if (impl_->opt_.collect_write_path_stats) {
            impl_->stats_.background_flush_ns.fetch_add(ElapsedNanos(flush_started),
                std::memory_order_relaxed);
            impl_->stats_.background_flushes.fetch_add(1, std::memory_order_relaxed);
        }
        if (!st.ok()) {
            // WR-D6: 后台 flush I/O 失败进入粘滞拒写态——已确认数据仍在 WAL，
            // 但维护通路已证明不能持久化新数据；继续收写只会让内存/WAL 无界
            // 增长且掩盖故障。冻结后写入口拒绝，重开（或前台 Flush 成功排空
            // 全部积压，瞬时故障场景）解除。唤醒可能停在背压/慢速等待的写者。
            impl_->bg_error_.store(true, std::memory_order_release);
            impl_->memtable_cv_.notify_all();
            impl_->background_cv_.notify_all();
            // 错误分支: 设置重试时间窗（now + bg_interval_ms，默认 50ms），
            // ScheduleFlushWork 在窗口内拒绝投单；返回 false 停止续投链。
            // 冻结期间不再自动重试（投单/巡检入口检查 bg_error_）；冷却窗口
            // 保留给前台 Flush 成功清除冻结后的续投链使用。
            // D.1+D.3: 统一事件通知（ERROR 日志 + 后台错误回调），并记重试冷却。
            NotifyBackgroundError(Status::IOError("background flush failed: " + st.ToString()));
            LogEvent(LogLevel::kWarn, "flush retry cooldown " +
                std::to_string(impl_->opt_.bg_interval_ms) + "ms armed");
            const auto retry_at = std::chrono::steady_clock::now() +
                std::chrono::milliseconds(impl_->opt_.bg_interval_ms);
            impl_->flush_retry_not_before_ms_.store(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    retry_at.time_since_epoch()).count(),
                std::memory_order_release);
            return false;
        }
        return true;
    }

    // ============================================================================
    // Compaction（归并）
    // ============================================================================

    // 功能: 请求 compaction：置 pending 标志并尝试投单（flush 完成后调用）。
    void DB::ScheduleCompaction() {
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
            impl_->bg_error_.load(std::memory_order_acquire)) return;   // WR-D6
        impl_->compaction_pending_.store(true, std::memory_order_release);
        ScheduleCompactionWork();
    }

    // 功能: 向 compaction 线程池投单，CAS 去重 + 尾部按 pending 续投。
    // 原理: 与 flush 调度同构；impl_->compaction_inflight_ 同时是背压 backlog 的
    //       "在途"分量（P1-5 快路径直接读它）。同一 DB 同时至多一个在途
    //       compaction 工单，工单内再由 impl_->compaction_mu_ 兜底互斥。
    // 线程安全: 可并发；投单失败回滚标志防卡死。
    void DB::ScheduleCompactionWork() {
        if (impl_->shutdown_.load(std::memory_order_acquire) || !impl_->scheduler_ ||
            impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
            impl_->bg_error_.load(std::memory_order_acquire)) return;   // WR-D6
        // C4: 失败冷却窗口内拒绝投单（与 flush 退避同构）。pending 标志保留，
        // 窗口过后由后台巡检补投；避免盘错/损坏时高频空转重试。
        const int64_t not_before =
            impl_->compaction_retry_not_before_ms_.load(std::memory_order_acquire);
        if (not_before > 0 && SteadyNowMs() < not_before) return;
        bool expected = false;
        if (!impl_->compaction_inflight_.compare_exchange_strong(expected, true,
            std::memory_order_acq_rel)) {
            // [COMPACT-DIAG] 临时：CAS 失败（已有在途）计数。
#ifdef LSM_BG_DIAG
            static std::atomic<uint64_t> cas_fail{ 0 };
            const auto n = cas_fail.fetch_add(1, std::memory_order_relaxed) + 1;
            if (n % 200 == 1) std::fprintf(stderr, "[COMPACT-DIAG] CAS fail #%llu (inflight stuck?)\n",
                (unsigned long long)n);
#endif
            return;
        }
        bool queued = false;
        try {
            {
                ScopedDurationRecorder submit_timer(impl_->stats_.compaction_schedule_submit,
                    impl_->opt_.collect_write_path_stats);
                queued = impl_->scheduler_->ScheduleCompaction([this] {
            struct InflightReset {
                std::atomic<bool>& flag;
                bool active = true;
                void Release() noexcept {
                    if (active) {
                        flag.store(false, std::memory_order_release);
                        active = false;
                    }
                }
                ~InflightReset() { Release(); }
            } reset{ impl_->compaction_inflight_ };
            try {
                CompactionWorkerBody();
            } catch (const std::exception& e) {
                std::fprintf(stderr, "[lsm] compaction worker exception: %s\n", e.what());
                // WR-D6：compaction 异常外泄时也冻结写入。
                impl_->bg_error_.store(true, std::memory_order_release);
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                NotifyBackgroundError(Status(Code::kIOError));
            } catch (...) {
                impl_->bg_error_.store(true, std::memory_order_release);
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                NotifyBackgroundError(Status(Code::kIOError));
            }
            // 收尾: 释放在途标志；期间若又有新 pending（flush 完成等）则续投。
            reset.Release();
            if (!impl_->shutdown_.load(std::memory_order_acquire) &&
                impl_->compaction_pending_.load(std::memory_order_acquire))
                ScheduleCompactionWork();
                });
            }
        }
        catch (...) {
            impl_->compaction_inflight_.store(false, std::memory_order_release);
            std::fprintf(stderr, "[lsm] compaction task submission failed; retry on next background tick\n");
            return;
        }
        if (!queued) impl_->compaction_inflight_.store(false, std::memory_order_release);
    }

    // 功能: compaction 池线程的工作体：清 pending → 持 impl_->compaction_mu_ 执行
    //       CompactLocked(false) 单轮归并（C0.2）。
    // 原理: 旧实现循环到策略选不出输入，大数据量下单个工单可长时间独占
    //       impl_->compaction_mu_（前台 Compact 与背压观测都被拖住）。改为每工单
    //       一轮：做完再探一次策略，仍有活就置 pending，由工单收尾的续投
    //       链或后台巡检（bg_interval_ms）分轮消化。
    // 线程安全: impl_->compaction_mu_ 保证同一 DB 同时只有一个归并在跑（前台
    //       Compact() 与后台工单共用这把锁），避免两份任务选中同一批 SST。
    void DB::CompactionWorkerBody() {
        // [COMPACT-DIAG] 临时：工单启动计数（区分调度卡死 vs 选取空）。
#ifdef LSM_BG_DIAG
        {
            static std::atomic<uint64_t> starts{ 0 };
            const auto n = starts.fetch_add(1, std::memory_order_relaxed) + 1;
            if (n % 20 == 1) std::fprintf(stderr, "[COMPACT-DIAG] worker START #%llu\n",
                (unsigned long long)n);
        }
#endif
        impl_->compaction_pending_.store(false, std::memory_order_release);
        // C2: impl_->compaction_mu_ 持有时长计时（获取等待 + 单轮归并全程）。
        TimedCompactionLock lk(impl_->compaction_mu_,
            impl_->stats_.compaction_lock_hold_ns,
            impl_->stats_.compaction_mutex_wait_ns,
            impl_->stats_.compaction_mutex_wait_latency,
            impl_->stats_.compaction_mutex_hold_latency,
            impl_->opt_.collect_write_path_stats);
        if (impl_->shutdown_.load(std::memory_order_acquire) ||
            impl_->superversion_publish_failed_.load(std::memory_order_acquire)) return;
        impl_->compaction_running_.fetch_add(1, std::memory_order_acq_rel);
        struct CompactionRunningGuard {
            std::atomic<int>& running;
            ~CompactionRunningGuard() {
                running.fetch_sub(1, std::memory_order_acq_rel);
            }
        } running_guard{ impl_->compaction_running_ };
        if (impl_->flush_running_.load(std::memory_order_acquire) > 0)
            impl_->stats_.overlap_events.fetch_add(1, std::memory_order_relaxed);
        // CompactLocked 及其策略/临时任务分配可能抛异常。调度器会捕获该异常，
        // 但 in-flight 记账必须在每条退出路径上释放，以免写背压卡住。
        Status st = CompactLocked(&lk, false);
        if (!st.ok()) {
            // WR-D6: 后台 compaction I/O 失败同样进入粘滞拒写态（输入文件仍
            // 在版本中，已确认数据不丢；但维护通路故障必须传导到 DB 状态而
            // 非仅日志重试）。前台 Compact 成功或重开解除。
            impl_->bg_error_.store(true, std::memory_order_release);
            impl_->memtable_cv_.notify_all();
            impl_->background_cv_.notify_all();
            // D.1+D.3: 统一事件通知（ERROR 日志 + 后台错误回调），并记重试冷却。
            NotifyBackgroundError(Status::IOError("background compaction stopped: " + st.ToString()));
            LogEvent(LogLevel::kWarn, "compaction retry cooldown " +
                std::to_string(impl_->opt_.bg_interval_ms) + "ms armed");
            // C4: 失败退避（参照 impl_->flush_retry_not_before_ms_ 先例）——设置
            // now + bg_interval_ms 冷却窗口，ScheduleCompactionWork 窗口内拒投；
            // 重新置 pending（工单开头已清），窗口过后由后台巡检补投重试。
            const auto retry_at = std::chrono::steady_clock::now() +
                std::chrono::milliseconds(impl_->opt_.bg_interval_ms);
            impl_->compaction_retry_not_before_ms_.store(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    retry_at.time_since_epoch()).count(),
                std::memory_order_release);
            impl_->compaction_pending_.store(true, std::memory_order_release);
            return;
        }
        // C0.2: 单轮后仍有可选任务 → 置 pending，收尾续投链接手下一轮。
        // C5: 与 CompactLocked 同一短窗口采样口径。
        Options pick_opt = impl_->opt_;
        pick_opt.observed_write_read_ratio = SampleWriteReadRatio();
        pick_opt.disable_intra_l0 =
            impl_->intra_l0_unproductive_.load(std::memory_order_relaxed);
        auto cur = impl_->versions_.Current();
        auto next_tasks = impl_->policy_->PickCompaction(*cur, pick_opt);
        // [COMPACT-DIAG] 临时：工单完成时的选取结果与 L0 数（定位冻结）。
#ifdef LSM_BG_DIAG
        {
            size_t l0n = (cur && !cur->levels.empty()) ? cur->levels[0].size() : 0;
            std::fprintf(stderr, "[COMPACT-DIAG] worker done st_ok=%d L0=%zu next_tasks=%zu intra_dis=%d\n",
                st.ok() ? 1 : 0, l0n, next_tasks.size(),
                impl_->intra_l0_unproductive_.load(std::memory_order_relaxed) ? 1 : 0);
        }
#endif
        if (!next_tasks.empty())
            impl_->compaction_pending_.store(true, std::memory_order_release);
    }

    // 功能: 前台同步 compaction 入口：持 impl_->compaction_mu_ 跑到无活可做。
    // 线程安全: 与后台工单互斥；返回后清 pending 防止后台空转一轮。
    Status DB::Compact() {
        // B.6: 只读实例无 compaction 语义（不写新 SST、不提交版本变更）。
        if (impl_->read_only_) return Status::IOError("database is read-only");
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
            impl_->versions_.CommitStateUncertain())
            return Status(Code::kIOError);
        try {
            // 后台工单在并行 Run 段会临时释放 compaction_mu_。先等待在途工单
            // 结束，再持锁并复查，避免前台 drain 与后台提交交错。
            while (impl_->compaction_inflight_.load(std::memory_order_acquire))
                std::this_thread::yield();
            TimedCompactionLock lk(impl_->compaction_mu_,
                impl_->stats_.compaction_lock_hold_ns,
                impl_->stats_.compaction_mutex_wait_ns,
                impl_->stats_.compaction_mutex_wait_latency,
                impl_->stats_.compaction_mutex_hold_latency,
                impl_->opt_.collect_write_path_stats);
            while (impl_->compaction_inflight_.load(std::memory_order_acquire)) {
                lk.UnlockForParallelRun();
                std::this_thread::yield();
                lk.RelockAfterParallelRun();
            }
            Status st = CompactLocked(&lk);
            impl_->compaction_pending_.store(false, std::memory_order_release);
            // WR-D6: 前台 Compact 成功证明归并通路恢复——清除后台冻结，
            // 让写准入与后台调度恢复（flush 积压仍需 Flush 排空或巡检补投）。
            if (st.ok() && impl_->bg_error_.exchange(false, std::memory_order_acq_rel)) {
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                LogEvent(LogLevel::kInfo,
                    "background maintenance recovered after successful foreground compaction");
            }
            return st;
        }
        catch (...) {
            // 临时 reader、compaction 任务与表元数据会分配内存。
            // RAII 释放锁，任务所属的输出仍可恢复。
            return Status(Code::kIOError);
        }
    }

    // C5: 采样 hybrid 读写比（短窗口）。窗口关闭（默认）时直接返回累计比，
    // 与既有口径逐字节一致；开启时用最近窗口增量比，样本不足回退累计比。
    // 调用方持 impl_->compaction_mu_，基线成员无并发访问。
    double DB::SampleWriteReadRatio() {
        const uint64_t puts = impl_->stats_.puts.load(std::memory_order_relaxed);
        const uint64_t gets = impl_->stats_.gets.load(std::memory_order_relaxed);
        const uint64_t total = puts + gets;
        double ratio = static_cast<double>(puts) /
            static_cast<double>(gets == 0 ? 1 : gets);
        if (impl_->opt_.hybrid_ratio_window > 0) {
            const uint64_t dputs = puts - impl_->ratio_window_puts_;
            const uint64_t dgets = gets - impl_->ratio_window_gets_;
            const uint64_t dtotal = dputs + dgets;
            // 窗口样本足够才用增量比（防噪声）；否则保留累计比。
            if (dtotal >= 64) {
                ratio = static_cast<double>(dputs) /
                    static_cast<double>(dgets == 0 ? 1 : dgets);
            }
            // 累计操作数达到窗口跨度即推进基线（滚动短窗口）。
            if (total - (impl_->ratio_window_puts_ + impl_->ratio_window_gets_) >=
                impl_->opt_.hybrid_ratio_window) {
                impl_->ratio_window_puts_ = puts;
                impl_->ratio_window_gets_ = gets;
            }
        }
        return ratio;
    }

    // 功能: "策略选输入 → 逐个归并 → 发布新视图"。drain=true 反复执行直到
    //       无活可做（前台 Compact/析构收尾）；drain=false 只做一轮（C0.2
    //       后台工单），剩余工作由 pending 续投/后台巡检分轮消化。
    // 原理: 每轮把实测读写比喂给策略（tiered/hybrid 据此权衡写放大与读放大）；
    //       L0 触发条件 level0_trigger（默认 4）由策略内部判定。
    // 线程安全: 调用方必须持 impl_->compaction_mu_（Locked 约定）。
    // 注意: 外层 while(true) 是 compaction 轮次循环，终止条件是策略返回空
    //       （所有层都达标）或单轮模式做完一轮；单轮内任一 DoCompaction
    //       失败立即上抛，已完成的轮次不回滚（各自已独立提交）。
    Status DB::CompactLocked(TimedCompactionLock* owner, bool drain) {
        // 纯观测计时，不参与写入、持久化或调度决策。
        ScopedLatencyTimer compaction_latency_timer(impl_->stats_.compaction_latency,
            impl_->opt_.collect_write_path_stats);
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        // 从任务准备到提交期间保持活跃快照集合稳定。TimedCompactionLock 在并行
        // 工作者运行时可能释放 compaction_mu_；这个独立的共享闸门保持持有，
        // 排除 GetSnapshot 注册。
        std::shared_lock snapshot_compaction_guard(impl_->snapshot_compaction_mu_);
        while (true) {
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            // 数据竞争修复（Linux TSan 实测）: 观测比值不得回填共享 impl_->opt_——
            // flush 线程 TableBuildOptions 在 impl_->flush_mu_ 下整拷 impl_->opt_，与这里的
            // impl_->compaction_mu_ 是不同的锁，写读并发即 data race（UB）。
            // 改为栈上局部副本承载观测值，impl_->opt_ 构造后真正只读。
            // C5: SampleWriteReadRatio 支持短窗口（默认关=累计比，口径不变）。
            Options pick_opt = impl_->opt_;
            pick_opt.observed_write_read_ratio = SampleWriteReadRatio();
            // 上一轮 L0 内部合并没把文件数降下来时，这次直接整层下推。
            pick_opt.disable_intra_l0 =
                impl_->intra_l0_unproductive_.load(std::memory_order_relaxed);

            auto current = impl_->versions_.Current();
            const size_t l0_before = (current && !current->levels.empty())
                ? current->levels[0].size() : 0;
            // C.1: max_parallel_compactions>1 且池线程足够时挑选多个文件集
            // 互不相交的任务并行归并；否则单任务（既有行为）。
            const int max_tasks = (impl_->opt_.max_parallel_compactions > 1 &&
                impl_->opt_.compaction_threads > 1)
                ? std::min(impl_->opt_.max_parallel_compactions, impl_->opt_.compaction_threads) : 1;
            std::vector<CompactionPolicy::Input> inputs;
            {
                ScopedDurationRecorder plan_timer(impl_->stats_.compaction_plan,
                    impl_->opt_.collect_write_path_stats);
                inputs = impl_->policy_->PickCompaction(*current, pick_opt, max_tasks);
            }
            if (inputs.empty()) break;

            bool intra_l0 = false;
            for (const auto& in : inputs)
                if (in.from_level == 0 && in.to_level == 0) intra_l0 = true;

            if (inputs.size() == 1) {
                // 单任务：顺序 Prepare→Run→Commit（持锁），与拆分前一致。
                auto st = DoCompaction(inputs[0]);
                if (!st.ok()) return st;
                impl_->stats_.compactions.fetch_add(1, std::memory_order_relaxed);
            }
            else {
                // C.1 多任务并行：先在锁内逐个 Prepare（收集 reader/快照，
                // 文件集互不相交由策略保证），再放锁并行 Run，最后重新持锁
                // 逐个 Commit（MANIFEST 提交串行）。trivial move 任务无 Run
                // 阶段，直接在 Commit 段处理（此处统一走 DoCompaction）。
                std::vector<CompactionJob> jobs(inputs.size());
                std::vector<bool> is_trivial(inputs.size(), false);
                bool prepare_failed = false;
                Status prepare_err;
                for (size_t i = 0; i < inputs.size(); ++i) {
                    if (inputs[i].trivial_move) { is_trivial[i] = true; continue; }
                    Status pst = PrepareCompactionJob(inputs[i], &jobs[i]);
                    if (!pst.ok()) { prepare_failed = true; prepare_err = pst; break; }
                }
                if (prepare_failed) return prepare_err;

                // 放锁并行 Run（仅非 trivial 任务）。★ 经调用方守卫的 lk
                // 放/回锁（单一所有权）——旧写法第二个 defer_lock 守卫接管
                // 同一 mutex 造成双重解锁 UB（间歇崩溃根因，已修复）。
                // Run 只读输入 reader（shared_ptr 保活）+ 写各自输出文件。
                {
                    owner->UnlockForParallelRun();
                    std::vector<std::thread> runners;
                    const auto run_job = [this, &jobs](size_t index) noexcept {
                        try {
                            RunCompactionJob(&jobs[index]);
                        }
                        catch (const std::exception& e) {
                            std::fprintf(stderr, "[DoCompaction] job %zu exception: %s\n",
                                index, e.what());
                            jobs[index].status = Status(Code::kIOError);
                        }
                        catch (...) {
                            std::fprintf(stderr, "[DoCompaction] job %zu unknown exception\n",
                                index);
                            jobs[index].status = Status(Code::kIOError);
                        }
                    };

                    // 创建辅助线程时的资源耗绝不能经仍是 joinable 的 std::thread
                    // 对象展开（那会终止进程）。已启动的工作者继续运行；调用线程
                    // 内联执行当前及所有剩余任务，然后 join 它们。
                    size_t next_job = 0;
                    try {
                        for (; next_job < jobs.size(); ++next_job) {
                            if (is_trivial[next_job]) continue;
                            const size_t index = next_job;
                            runners.emplace_back([&run_job, index] { run_job(index); });
                        }
                    }
                    catch (const std::exception& e) {
                        std::fprintf(stderr,
                            "[DoCompaction] helper thread creation failed; running remaining jobs inline: %s\n",
                            e.what());
                        for (size_t i = next_job; i < jobs.size(); ++i)
                            if (!is_trivial[i]) run_job(i);
                    }
                    catch (...) {
                        std::fprintf(stderr,
                            "[DoCompaction] helper thread creation failed; running remaining jobs inline\n");
                        for (size_t i = next_job; i < jobs.size(); ++i)
                            if (!is_trivial[i]) run_job(i);
                    }
                    for (auto& t : runners) {
                        if (t.joinable()) t.join();
                    }
                    owner->RelockAfterParallelRun();
                }

                // 重新持锁逐个提交（串行）+ trivial move。任一 Run 失败则
                // 跳过其提交（输出已由 Run 清理），但继续提交其余成功任务。
                Status first_err;
                for (size_t i = 0; i < inputs.size(); ++i) {
                    Status st;
                    if (is_trivial[i]) {
                        st = DoCompaction(inputs[i]);
                    }
                    else if (!jobs[i].status.ok()) {
                        st = jobs[i].status;   // Run 失败，不提交
                    }
                    else {
                        st = CommitCompactionJob(&jobs[i]);
                    }
                    if (st.ok()) impl_->stats_.compactions.fetch_add(1, std::memory_order_relaxed);
                    else if (first_err.ok()) first_err = st;
                }
                if (!first_err.ok()) return first_err;
            }
            {
                auto after = impl_->versions_.Current();
                const size_t l0_after = (after && !after->levels.empty())
                    ? after->levels[0].size() : 0;
                // 原地合并没有少文件：记住，下一轮禁止再选 intra-L0。
                // 其它任务（含整层 L0→L1）成功后允许以后再试内部合并。
                if (intra_l0 && l0_after >= l0_before)
                    impl_->intra_l0_unproductive_.store(true, std::memory_order_relaxed);
                else if (!intra_l0)
                    impl_->intra_l0_unproductive_.store(false, std::memory_order_relaxed);
            }
            {
                // 本轮版本已变，发布新读视图让读者看到归并后的布局。
                // L0 文件数一并写进 impl_->l0_file_count_，唤醒可能正在等 L0 降下来的写者。
                std::lock_guard lk(impl_->memtable_mu_);
                if (!PublishSuperVersionLocked())
                    return Status::IOError("reopen required");
            }
            impl_->memtable_cv_.notify_all();
            if (!drain) break;   // C0.2: 后台单轮模式——一轮即返回
        }
        return Status::OK();
    }

    // 功能: 执行一次归并：收集输入 reader → impl_->compaction_io_->Run 归并产出
    //       输出 SST → SyncDir → 打开输出 reader → VersionEdit（删输入+加输出）
    //       → LogAndApply 安装 → 清理旧 SST 与缓存。
    // 参数: input 策略选定的任务（from_level/to_level/输入文件号集合）。
    // 返回: OK 或错误；提交失败时输入输出文件都保留（见下），由恢复裁决。
    // 线程安全: 调用方持 impl_->compaction_mu_；取号走 impl_->file_number_mu_；
    //       LogAndApply 内部串行写 MANIFEST。
    // 注意: 输入选取在策略（PickCompaction）：L0 因 key 重叠必须整簇归并，
    //       Ln 按 score/size 选；本函数只负责执行与安装。归并不推进
    //       VersionSet::last_sequence（已刷盘水位只由 flush 按该表末序号
    //       写入，否则未刷盘 WAL 会在恢复时被跳过）。背压联动：在途
    //       compaction 计入 backlog（见 WaitForWriteCapacity）。
    Status DB::DoCompaction(const CompactionPolicy::Input& input) {
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        auto current = impl_->versions_.Current();

        // C3 trivial move：单文件 Ln→Ln+1 无重叠——只改元数据层归属，
        // 不读不写数据块（文件内容逐字节不动，墓碑原样保留）。
        if (input.trivial_move && input.input_file_numbers.size() == 1 &&
            input.from_level >= 1 && input.to_level == input.from_level + 1) {
            const uint64_t num = input.input_file_numbers[0];
            const Version::FileMeta* meta = nullptr;
            if (input.from_level >= 0 &&
                input.from_level < static_cast<int>(current->levels.size())) {
                for (const auto& f : current->levels[input.from_level])
                    if (f.number == num) { meta = &f; break; }
            }
            if (!meta) return Status::IOError("trivial move input not in version");
            VersionEdit edit;
            edit.DeleteFile(input.from_level, num);
            // 文件号不变、内容不变；末序号与 meta 范围随元数据透传（tag6/tag10）。
            edit.AddFile(input.to_level, num, meta->smallest_ikey,
                meta->largest_ikey, meta->file_size, meta->last_sequence,
                meta->meta_smallest_user, meta->meta_largest_user);
            // 不推进 last_sequence。它是「已刷进 SST 的水位」，只由 flush 按
            // 该表自己的末序号写入。compaction 期间 memtable 里还有更大的
            // 序号；写进去会让恢复把尚未进 SST 的 WAL 记录当成已固化而跳过。
            Status st;
            {
                std::lock_guard lk(impl_->memtable_mu_);
                if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                    return Status::IOError("reopen required");
                ScopedDurationRecorder manifest_timer(impl_->stats_.compaction_manifest_commit,
                    impl_->opt_.collect_write_path_stats);
                st = impl_->versions_.LogAndApply(&edit, { meta->reader });
            }
            if (!st.ok()) {
                std::fprintf(stderr,
                    "[DoCompaction] trivial move LogAndApply FAILED (L%d→L%d): %s\n",
                    input.from_level, input.to_level, st.ToString().c_str());
                return st;
            }
            impl_->stats_.compactions.fetch_add(1, std::memory_order_relaxed);
            return Status::OK();
        }

        // C.1: 常规归并拆为 Prepare（持锁收集）→ Run（锁外执行）→ Commit
        // （持锁提交）三段。单任务路径在此顺序调用，行为与拆分前逐句一致；
        // 多任务并行路径由 CompactLocked 分别调度三段。
        CompactionJob job;
        Status st = PrepareCompactionJob(input, &job);
        if (!st.ok()) return st;
        RunCompactionJob(&job);
        if (!job.status.ok()) return job.status;
        return CommitCompactionJob(&job);
    }

    // C.1: 准备段——建文件号索引、收集输入 reader、注入活跃快照、派生建表
    // 选项。不执行归并 I/O。调用方持 impl_->compaction_mu_（读版本与快照注册表）。
    Status DB::PrepareCompactionJob(const CompactionPolicy::Input& input, CompactionJob* job) {
        ScopedDurationRecorder prepare_timer(impl_->stats_.compaction_prepare,
            impl_->opt_.collect_write_path_stats);
        auto current = impl_->versions_.Current();
        job->input = input;
        // B.3: 注入活跃快照列表（升序瞬时拷贝）——归并须保留每个快照可见
        // 的最新版本（含墓碑）。无快照时列表为空，丢弃判定退化为原逻辑。
        job->input.active_snapshots = impl_->snapshots_->Sorted();
        job->build_opt = TableBuildOptions(input.to_level);

        // P1 4.5：一次遍历版本的所有层，建 文件号 → (reader, size, level) 索引。
        struct InputFileInfo {
            std::shared_ptr<TableReader> reader;
            uint64_t size;
            int level;
        };
        std::unordered_map<uint64_t, InputFileInfo> input_index;
        input_index.reserve(input.input_file_numbers.size() * 2);
        for (int lvl = 0; lvl < static_cast<int>(current->levels.size()); ++lvl) {
            for (const auto& f : current->levels[lvl]) {
                input_index.emplace(f.number, InputFileInfo{ f.reader, f.file_size, lvl });
            }
        }
        job->readers.reserve(input.input_file_numbers.size());
        job->input_bytes = 0;
        // 循环意图: 按输入号查表取 reader 并累计输入字节；查不到说明
        // 版本与策略输入不一致（错误分支），拒绝执行而不是静默漏文件。
        for (uint64_t num : input.input_file_numbers) {
            auto it = input_index.find(num);
            if (it == input_index.end()) {
                std::fprintf(stderr,
                    "[DoCompaction] reader not found for file %llu\n",
                    (unsigned long long)num);
                return Status::IOError("input SST not in version");
            }
            job->readers.push_back(it->second.reader);
            job->input_levels[num] = it->second.level;
            job->input_bytes += it->second.size;
        }
        return Status::OK();
    }

    // C.1: 执行段——锁外跑 impl_->compaction_io_->Run。多任务文件集互不相交可并行；
    // 取号回调内部短持 impl_->file_number_mu_，block cache 自身线程安全。
    void DB::RunCompactionJob(CompactionJob* job) {
        // 此区间覆盖输入迭代、归并与输出 SST 构建；内部存在流水线和并行 I/O，
        // 不可与读取/写出字节计数或其它 inclusive 阶段直接相加。
        ScopedDurationRecorder run_timer(impl_->stats_.compaction_run,
            impl_->opt_.collect_write_path_stats);
        auto allocate = [this](uint64_t* number) -> Status {
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            std::lock_guard number_lock(impl_->file_number_mu_);
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            return impl_->versions_.NewFileNumber(number);
        };
        // CP-D2: 自定义执行器或内部意外异常不得逃逸出执行段——统一转错误码，
        // outputs 清空（失败不提交）；残留半成品文件由 Recover 清孤儿兜底。
        try {
            job->status = impl_->compaction_io_->Run(job->input, job->readers, impl_->opt_.db_path,
                allocate, job->build_opt, impl_->merge_op_.get(), &job->outputs);
        }
        catch (const std::exception& e) {
            std::fprintf(stderr, "[DoCompaction] Run threw: %s\n", e.what());
            job->outputs.clear();
            job->status = Status::IOError("compaction run threw");
        }
        catch (...) {
            std::fprintf(stderr, "[DoCompaction] Run threw\n");
            job->outputs.clear();
            job->status = Status::IOError("compaction run threw");
        }
        if (!job->status.ok()) {
            std::fprintf(stderr, "[DoCompaction] Run failed: %s\n",
                job->status.ToString().c_str());
            return;
        }
        impl_->stats_.compaction_input_bytes.fetch_add(job->input_bytes, std::memory_order_relaxed);
        uint64_t output_bytes = 0;
        for (const auto& output : job->outputs) output_bytes += output.file_size;
        impl_->stats_.compaction_output_bytes.fetch_add(output_bytes, std::memory_order_relaxed);
        // 写放大治理观测：按目标层分解产出字节与任务数（越界钳到末槽）。
        const size_t slot = std::min<size_t>(
            static_cast<size_t>(std::max(0, job->input.to_level)),
            AtomicStats::kLevelStatSlots - 1);
        impl_->stats_.compaction_output_by_level[slot].fetch_add(output_bytes, std::memory_order_relaxed);
        impl_->stats_.compaction_tasks_by_level[slot].fetch_add(1, std::memory_order_relaxed);
    }

    // C.1: 提交段——SyncDir → 打开输出 reader → LogAndApply → 清理旧 SST。
    // 调用方持 impl_->compaction_mu_（MANIFEST 提交串行）。失败保留输入输出由恢复裁决。
    Status DB::CommitCompactionJob(CompactionJob* job) {
        ScopedDurationRecorder commit_timer(impl_->stats_.compaction_commit,
            impl_->opt_.collect_write_path_stats);
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        const auto& input = job->input;
        auto& outputs = job->outputs;
        // 关键: 提交前先 SyncDir 固化输出文件目录项；失败则删全部输出回滚
        // （尚未提交，输入文件仍在版本中，删除输出是安全的）。
        Status st;
        {
            ScopedDurationRecorder dir_sync_timer(impl_->stats_.compaction_directory_sync,
                impl_->opt_.collect_write_path_stats);
            st = FileSystem::Default()->SyncDir(impl_->opt_.db_path);
        }
        if (!st.ok()) {
            for (const auto& output : outputs)
                (void)FileSystem::Default()->DeleteFile(impl_->opt_.db_path + "/" +
                    std::to_string(output.file_number) + ".sst");
            return st;
        }
        // 打开输出 reader（任一失败删全部输出回滚，仍未提交，安全）。
        std::vector<std::shared_ptr<TableReader>> out_readers;
        for (auto& m : outputs) {
            std::string path = impl_->opt_.db_path + "/" +
                std::to_string(m.file_number) + ".sst";
            std::shared_ptr<TableReader> r;
            {
                ScopedDurationRecorder reader_timer(impl_->stats_.compaction_reader_open,
                    impl_->opt_.collect_write_path_stats);
                r = TableReader::Open(path, impl_->block_cache_, impl_->opt_.use_mmap_reads,
                    impl_->opt_.use_direct_io_reads);
            }
            if (!r) {
                std::fprintf(stderr,
                    "[DoCompaction] cannot reopen output SST %s\n", path.c_str());
                for (auto& m2 : outputs)
                    FileSystem::Default()->DeleteFile(
                        impl_->opt_.db_path + "/" +
                        std::to_string(m2.file_number) + ".sst");
                return Status::IOError("cannot reopen output SST");
            }
            out_readers.push_back(std::move(r));
        }
        // 一次编辑同时"删输入 + 加输出"，LogAndApply 原子安装。
        VersionEdit edit;
        for (uint64_t num : input.input_file_numbers) {
            auto it = job->input_levels.find(num);
            if (it != job->input_levels.end())
                edit.DeleteFile(it->second, num);
        }
        for (auto& m : outputs) {
            edit.AddFile(input.to_level, m.file_number,
                m.smallest_ikey, m.largest_ikey, m.file_size, m.last_sequence,
                m.meta_smallest_user, m.meta_largest_user);
        }
        // 将 MANIFEST 提交与 flush 的 immutable 队列迁移串行化。flush 可能在
        // 本轮 compaction 达到最终合并的 SuperVersion 安装之前就发布这个已提交
        // 的 Version。
        {
            std::lock_guard lk(impl_->memtable_mu_);
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            // 同 trivial move：归并不抬高已刷盘水位（见上）。
            {
                ScopedDurationRecorder manifest_timer(impl_->stats_.compaction_manifest_commit,
                    impl_->opt_.collect_write_path_stats);
                st = impl_->versions_.LogAndApply(&edit, out_readers);
            }
        }
        if (!st.ok()) {
            std::fprintf(stderr,
                "[DoCompaction] LogAndApply FAILED (L%d→L%d); preserving inputs and outputs: %s\n",
                input.from_level, input.to_level, st.ToString().c_str());
            return st;
        }
        // 清理旧 SST：先逐出缓存块再删文件；删除失败只告警（孤儿可被恢复识别）。
        ScopedDurationRecorder reclaim_timer(impl_->stats_.compaction_reclaim,
            impl_->opt_.collect_write_path_stats);
        bool deleted_any = false;
        for (uint64_t num : input.input_file_numbers) {
            if (impl_->block_cache_) impl_->block_cache_->EvictFile(num);
            Status delete_status = FileSystem::Default()->DeleteFile(
                impl_->opt_.db_path + "/" + std::to_string(num) + ".sst");
            if (!delete_status.ok() && !delete_status.IsNotFound())
                std::fprintf(stderr, "[DoCompaction] obsolete SST cleanup failed: %s\n",
                    delete_status.ToString().c_str());
            else
                deleted_any = true;
        }
        // PL-D6: 删除后 SyncDir 固化目录项，防止掉电复活已删 SST。复活本身
        // 不破坏正确性（MANIFEST 已提交删除，Recover 孤儿清理会再回收），
        // 但删除的持久化预期需要目录同步兑现。失败仅告警——与删除失败同
        // 口径：提交已完成，回收可由下次打开幂等重试。
        if (deleted_any) {
            ScopedDurationRecorder reclaim_dir_sync_timer(impl_->stats_.compaction_directory_sync,
                impl_->opt_.collect_write_path_stats);
            Status sync_status = FileSystem::Default()->SyncDir(impl_->opt_.db_path);
            if (!sync_status.ok())
                std::fprintf(stderr, "[DoCompaction] obsolete SST directory sync failed: %s\n",
                    sync_status.ToString().c_str());
        }
        return Status::OK();
    }

    // 功能: 前台同步 flush：先轮转把活动表封存，再把 immutable 队列全部
    //       刷成 SST。返回后所有已确认写入都已固化（WAL 可清理）。
    // 线程安全: impl_->flush_mu_ 与后台 flush 工单互斥；轮转自身有锁协议。
    // 注意: while(true) 是排空循环——每轮刷一批（串行路径一批=1 张表），
    //       终止于队列空；任一批失败立即上抛，剩余队列留给后台重试。
    Status DB::Flush() {
        // B.6: 只读实例无刷盘语义（不建 SST、不动 MANIFEST/WAL）。
        if (impl_->read_only_) return Status::IOError("database is read-only");
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return impl_->PreferManifestWorkerFailure(Status(Code::kIOError));
        if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
            return Status(Code::kIOError);
        // WR-D6: 前台 Flush 是冻结态的显式恢复入口——bg_error_ 时不拒绝，
        // 允许调用方在瞬时故障消除后重试排空积压；成功排空即清除冻结。
        // 前台失败不置冻结：错误已直接返回给调用方，且 WAL 仍是完好的
        // 持久化来源（后台失败才需要粘滞态替调用方把关）。
        try {
            Status st = RotateMemtable();
            if (!st.ok()) return impl_->PreferManifestWorkerFailure(st);
            // C2: impl_->flush_mu_ 获取等待计时（与后台工单同一计数器）。
            TimedFlushLock flush_lock(impl_->flush_mu_,
                impl_->stats_.flush_mutex_wait_ns, impl_->stats_.flush_mutex_hold_ns,
                impl_->stats_.flush_mutex_wait_latency, impl_->stats_.flush_mutex_hold_latency,
                impl_->opt_.collect_write_path_stats);
            while (true) {
                {
                    std::lock_guard memtable_lock(impl_->memtable_mu_);
                    if (impl_->immutable_mems_.empty()) {
                        // WR-D6: 全部积压已持久化且元数据已提交——维护通路被
                        // 证明恢复，清除粘滞冻结并唤醒等待的写者/巡检。
                        if (impl_->bg_error_.exchange(false, std::memory_order_acq_rel)) {
                            impl_->memtable_cv_.notify_all();
                            impl_->background_cv_.notify_all();
                            LogEvent(LogLevel::kInfo,
                                "background maintenance recovered after successful flush drain");
                        }
                        return Status::OK();
                    }
                }
                // !=1 批量构建；<0 自适应就绪即落盘。
                st = (impl_->opt_.parallel_flush_builders != 1)
                    ? FlushImmutablesParallel(impl_->opt_.parallel_flush_builders < 0
                        ? (std::numeric_limits<size_t>::max)()
                        : static_cast<size_t>(impl_->opt_.parallel_flush_builders),
                        impl_->opt_.parallel_flush_builders < 0)
                    : FlushOldestImmutable();
                if (!st.ok()) return impl_->PreferManifestWorkerFailure(st);
            }
        }
        catch (...) {
            // Flush 在暂存 builder、version 或 vector 时会分配内存。
            // 提交路径按提交不确定性保留 WAL/SST；应返回 Status，
            // 而不是让 bad_alloc 经 API 外泄。
            return impl_->PreferManifestWorkerFailure(Status(Code::kIOError));
        }
    }

    // ============================================================================
    // B.4 检查点
    // ============================================================================

    // 功能: 创建一致性检查点（契约与原理见 db.h 声明处注释）。
    // 流程: 前置校验 → 逐层建父目录/验目标空 → checkpoint_serial_mu_ 串行化 →
    //   write_mu_ 独占排空在途写者并关闭写准入 → Flush → compaction_mu_ +
    //   flush_mu_ 冻结布局 → 全部产物写入临时目录 dir + ".tmp"（MANIFEST 快照、
    //   SST 硬链接/复制、空 WAL 段）→ SyncDir(tmp) → 原子 RenameFile(tmp, dir)
    //   → SyncDir(dir 父目录) 持久化目录项 → RAII 恢复写准入。
    // 锁序: checkpoint_serial_mu_ → write_mu_ → checkpoint_gate_mu_；
    //   随后释放 write_mu_ 执行 Flush；布局锁顺序 compaction_mu_ → flush_mu_；
    //   SnapshotForCheckpoint 内部短暂持 versions_.mu_。
    // 原子发布（CP-02）: 构建全程目标目录不可见半成品；rename 是唯一发布点，
    //   外部观察者要么看不到目标目录、要么看到完整可用的检查点。tmp 与 dir
    //   同父目录保证同卷 rename（Windows MoveFileExW / POSIX rename 均原子）。
    // 失败语义: 任一步失败 best-effort 删除 tmp 内全部文件后移除 tmp 目录并
    //   SyncDir 父目录（NotFound 容忍）；目标目录不被创建（调用方预置的空
    //   目录保留原样）。若清理失败残留 "<dir>.tmp"，后续调用 fail-closed 拒绝
    //   （可能是崩溃残留，不自动删除未知数据），须人工确认后清理再重试；
    //   主库状态全程不受影响。
    Status DB::CreateCheckpoint(const std::string& dir) {
        bool owns_tmp_directory = false;
        bool published = false;
        std::string tmp;
        try {
        // 分支: 只读实例无刷盘语义，不能产生一致性固化点。
        if (impl_->read_only_) return Status::IOError("database is read-only");
        // 分支: MANIFEST 提交状态不确定——元数据可能半写，禁止复制。
        if (impl_->versions_.CommitStateUncertain())
            return Status::IOError("MANIFEST commit state is uncertain; reopen database");
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        if (dir.empty()) return Status::InvalidArgument("empty checkpoint directory");
        // 在检查/创建目标目录之前先串行化。否则两个并发调用对同一空路径都可能在
        // 任一方发布文件前通过 GetChildren，随后第二次调用可能覆盖第一次。
        std::unique_lock checkpoint_serial_lock(impl_->checkpoint_serial_mu_);
        // 分支: 目标与主库同目录（规范化比较，防 "./db" 与 "db" 别名绕过）。
        if (CanonicalDbPath(dir) == CanonicalDbPath(impl_->opt_.db_path))
            return Status::InvalidArgument("checkpoint directory must differ from db_path");

        auto fs = FileSystem::Default();
        // CP-02: 全部产物先写入兄弟临时目录 tmp = dir + ".tmp"，完成后原子
        // rename 发布为 dir。构建期间目标目录不可见半成品（CURRENT 不再是
        // 中途可见的伪 ready 标记）。tmp 与 dir 同父目录 → 必然同卷，rename
        // 原子性由平台保证（POSIX rename / Windows MoveFileExW）。
        // checkpoint_serial_mu_ 已串行化本 API，tmp 命名无并发冲突；已存在
        // 的 tmp 只可能是上次崩溃/清理失败的残留，fail-closed 拒绝（不自动
        // 删除未知数据，由调用方确认后清理再重试）。
        tmp = dir + ".tmp";
        {
            Status exists = fs->FileExists(tmp);
            if (exists.ok())
                return Status::IOError(
                    "stale checkpoint temporary directory exists: " + tmp +
                    "; remove it manually after confirming it is not needed");
            if (!exists.IsNotFound()) return exists;
        }
        // 目标目录校验：不存在 → rename 直接发布；已存在 → 必须是空目录
        //（发布前移除该空目录再 rename；非空一律拒绝，防混入旧文件破坏
        // 检查点自足性）。FileExists 对目录同样返回 OK（access/GetFileAttributes）。
        bool preexisting_empty_dir = false;
        {
            Status exists = fs->FileExists(dir);
            if (exists.ok()) {
                std::vector<std::string> children;
                Status st = fs->GetChildren(dir, &children);
                if (!st.ok()) return st;   // 非目录等异常如实上抛
                if (!children.empty())
                    return Status::InvalidArgument("checkpoint directory is not empty: " + dir);
                preexisting_empty_dir = true;
            }
            else if (!exists.IsNotFound()) return exists;
        }
        // 逐层创建父目录链（CreateDirIfMissing 不递归）：沿 parent_path 链
        // 收集 dir 的全部祖先（不含 dir 自身——dir 由最终 rename 发布），
        // 反转后从根到叶依次建，已存在幂等放行。
        // 不用 path 迭代器拆分——Windows 下根分隔符是独立分量，会拼出
        // "C://" 这类非法路径；parent_path 链天然给出合法祖先目录。
        // 根目录（盘符根 "C:"/"C:/" 或 POSIX "/"）必然已存在且不可创建
        // （"C:" 是驱动器相对路径，CreateDirectoryW 会拒绝）——直接跳过。
        std::string parent_dir;
        {
            std::vector<std::string> ancestors;
            std::vector<std::string> created_ancestors;
            std::filesystem::path p(dir);
            {
                std::filesystem::path parent = p.parent_path();
                parent_dir = parent.empty() ? std::string(".") : parent.generic_string();
                p = parent.empty() ? std::filesystem::path(".") : parent;
            }
            while (true) {
                if (p != p.root_path())
                    ancestors.push_back(p.generic_string());
                std::filesystem::path parent = p.parent_path();
                // 终止: 无父目录（盘符 "C:"）或父等于自身（POSIX 根 "/"）。
                if (parent.empty() || parent == p) break;
                p = parent;
            }
            for (auto it = ancestors.rbegin(); it != ancestors.rend(); ++it) {
                // 只记录"本次新建"的分量：已存在的祖先没有新目录项需要
                // 持久化，也不得对其强制 SyncDir——Windows 上系统目录
                // （如 C:\Users）可能拒绝写权限打开，对既有目录刷盘失败
                // 不代表检查点不可持久化，反而会把正常创建误判为 IOError。
                const bool preexisting = fs->FileExists(*it).ok();
                Status st = fs->CreateDirIfMissing(*it);
                if (!st.ok()) return st;
                if (!preexisting) created_ancestors.push_back(*it);
            }
            // 在各自所在目录中持久化每个新建路径分量。发布 rename 之后的
            // 最终 SyncDir(parent) 持久化检查点目录项本身；若不同步祖先目录，
            // 成功返回后仍可能在崩溃中丢失中间目录名。
            // 每个新建分量的父目录要么也是本次新建（其目录项在更上一层
            // 的 SyncDir 中持久化），要么是既有目录（分量创建后 SyncDir
            // 该既有目录即可）。根目录（"C:/" / "/"）永不新建、永不刷盘。
            for (const auto& created : created_ancestors) {
                std::filesystem::path parent =
                    std::filesystem::path(created).parent_path();
                if (parent.empty()) parent = ".";
                if (parent == std::filesystem::path(created).root_path()) continue;
                Status st = fs->SyncDir(parent.generic_string());
                if (!st.ok()) return st;
            }
        }
        // 创建 tmp。从这里起 tmp 内每个文件都属于本次尝试；此前不得清理
        //（调用方预置的非空目标目录必须原样保留）。
        {
            Status st = fs->CreateDirIfMissing(tmp);
            if (!st.ok()) return st;
        }
        owns_tmp_directory = true;

        // 失败收口: best-effort 删除 tmp 内全部已建文件 → 移除 tmp 目录 →
        // SyncDir 父目录持久化清理。tmp 由本次尝试创建，其中任何文件都是
        // 本次产物，整体清扫即可覆盖元数据复制中途失败留下的半套
        // MANIFEST/CURRENT。目标目录从未被写入；调用方预置的空目录保留。
        // FileSystem 接口无 DeleteDir，空目录移除用 std::filesystem::remove
        //（等价 rmdir，目录非空时失败——此时残留 tmp 使后续调用 fail-closed）。
        // 定义于 Flush 之前：tmp 已创建，任何后续失败（含 Flush）都必须
        // 清理 tmp，否则残留会让后续调用 fail-closed 拒绝。
        auto fail = [&](Status err) -> Status {
            std::vector<std::string> children;
            if (fs->GetChildren(tmp, &children).ok()) {
                for (const auto& name : children) {
                    Status del = fs->DeleteFile(tmp + "/" + name);
                    if (!del.ok() && !del.IsNotFound())
                        std::fprintf(stderr, "[Checkpoint] cleanup failed: %s\n",
                            del.ToString().c_str());
                }
            }
            std::error_code ec;
            std::filesystem::remove(tmp, ec);
            if (ec)
                std::fprintf(stderr,
                    "[Checkpoint] stale temporary directory retained: %s (%s); "
                    "later calls fail closed until it is removed\n",
                    tmp.c_str(), ec.message().c_str());
            // 尽力持久化清理。若这也失败，调用方必须把 "<dir>.tmp" 视为不可用，
            // 并在重试前将其移除。
            Status cleanup_sync = fs->SyncDir(parent_dir);
            if (!cleanup_sync.ok())
                std::fprintf(stderr, "[Checkpoint] cleanup directory sync failed: %s\n",
                    cleanup_sync.ToString().c_str());
            return err;
        };

        // 在共享 mutex 边界关闭写入准入。已有写者在 checkpoint_active_ 发布前
        // 排空；之后的写者释放共享锁并等待，直到检查点拥有完整的持久化映像。
        {
            std::unique_lock write_lock(impl_->write_mu_);
            std::lock_guard gate_lock(impl_->checkpoint_gate_mu_);
            impl_->checkpoint_active_.store(true, std::memory_order_release);
        }
        struct CheckpointGateRelease {
            Impl* impl;
            ~CheckpointGateRelease() {
                {
                    std::lock_guard gate_lock(impl->checkpoint_gate_mu_);
                    impl->checkpoint_active_.store(false, std::memory_order_release);
                }
                impl->checkpoint_gate_cv_.notify_all();
            }
        } checkpoint_gate_release{ impl_.get() };

        // 关闭准入后执行 Flush：闸门之前完成的写入现在都在 SST 中；
        // 后续写者不能改动下方复制的 WAL 清单。
        Status st = Flush();
        if (!st.ok()) return fail(st);

        // 冻结布局：checkpoint gate 阻止新写入；compaction_mu_ 挡归并（防 SST 被删），
        // flush_mu_ 挡后台刷盘（防元数据在复制窗口内变动）。检查点创建期间写者等待，
        // 避免将 Flush 之后的 WAL 元数据与空 WAL 占位文件拼成不一致快照。
        // C2: 冻结段两把锁同样计时；声明顺序保持 compaction→flush 锁序。
        TimedCompactionLock comp_lk(impl_->compaction_mu_,
            impl_->stats_.compaction_lock_hold_ns,
            impl_->stats_.compaction_mutex_wait_ns,
            impl_->stats_.compaction_mutex_wait_latency,
            impl_->stats_.compaction_mutex_hold_latency,
            impl_->opt_.collect_write_path_stats);
        TimedFlushLock flush_lk(impl_->flush_mu_,
            impl_->stats_.flush_mutex_wait_ns, impl_->stats_.flush_mutex_hold_ns,
            impl_->stats_.flush_mutex_wait_latency, impl_->stats_.flush_mutex_hold_latency,
            impl_->opt_.collect_write_path_stats);

        std::vector<uint64_t> live;
        uint64_t log_number = 0;
        bool wal_tracking_enabled = false;
        std::vector<std::pair<uint64_t, uint32_t>> wal_segments;
        // CP-02: 快照 MANIFEST/CURRENT 先于 SST/WAL 物化写入 tmp——但 tmp
        // 不是对外契约路径，外部观察者在 rename 之前看不到任何检查点内容。
        // 目标目录只在发布点一次性出现完整可用的检查点（原子发布）。
        st = impl_->versions_.SnapshotForCheckpoint(tmp, &live, &log_number,
            &wal_tracking_enabled, &wal_segments);
        if (!st.ok()) return fail(st);

        // SST 逐个硬链接；任何失败（跨卷/文件系统不支持/权限）回退全量复制。
        bool copy_fallback_announced = false;
        for (uint64_t num : live) {
            const std::string name = std::to_string(num) + ".sst";
            const std::string src = impl_->opt_.db_path + "/" + name;
            const std::string dst = tmp + "/" + name;
            Status link = fs->LinkFile(src, dst);
            if (!link.ok()) {
                if (!copy_fallback_announced) {
                    std::fprintf(stderr,
                        "[Checkpoint] hard link unavailable (%s); falling back to copy\n",
                        link.ToString().c_str());
                    copy_fallback_announced = true;
                }
                link = fs->CopyFile(src, dst);
            }
            if (!link.ok()) return fail(link);
        }

        // WAL 占位文件必须与同一 MANIFEST snapshot 中的 tracked generation
        // high-water 完全一致。Flush + write gate 保证所有被复制的活动 generation
        // 都是空的；仅创建 segment 0 会使 MANIFEST 引用的预建高位段缺失。
        if (wal_tracking_enabled) {
            if (wal_segments.empty())
                return fail(Status::Corruption(
                    "checkpoint MANIFEST tracks WAL but has no active generation"));
            for (const auto& [generation, highest_segment] : wal_segments) {
                for (uint64_t segment = 0; segment <= highest_segment; ++segment) {
                    const std::string name = segment == 0
                        ? "WAL-" + std::to_string(generation) + ".log"
                        : "WAL-" + std::to_string(generation) + "_" +
                            std::to_string(segment) + ".log";
                    std::unique_ptr<WritableFile> wf;
                    st = fs->NewWritableFile(tmp + "/" + name, &wf);
                    if (!st.ok()) return fail(st);
                    st = wf->Sync();
                    if (!st.ok()) return fail(st);
                }
            }
        }
        else {
            // Legacy 检查点：保留历史的单 WAL 占位符。
            std::string wal_name;
            if (log_number != 0)
                wal_name = "WAL-" + std::to_string(log_number) + ".log";
            else if (impl_->versions_.LastSequence() != 0)
                wal_name = "wal.log";
            if (!wal_name.empty()) {
                std::unique_ptr<WritableFile> wf;
                st = fs->NewWritableFile(tmp + "/" + wal_name, &wf);
                if (!st.ok()) return fail(st);
                st = wf->Sync();
                if (!st.ok()) return fail(st);
            }
        }

        // tmp 内部文件项全部持久化后才允许发布。
        st = fs->SyncDir(tmp);
        if (!st.ok()) return fail(st);

        // 原子发布点: 预置空目录先移除（rename 目标必须不存在——Windows
        // MoveFileExW 不能替换目录，POSIX rename 替换空目录虽合法，统一
        // 先移除保证两平台同一语义），再 rename(tmp, dir)。
        if (preexisting_empty_dir) {
            std::error_code ec;
            std::filesystem::remove(dir, ec);   // 仅移除已验空的目录（rmdir）
            if (ec)
                return fail(Status::IOError(
                    "cannot remove pre-existing empty checkpoint directory: " + dir));
        }
        st = fs->RenameFile(tmp, dir);
        if (!st.ok()) return fail(st);
        owns_tmp_directory = false;   // tmp 已发布为 dir
        published = true;
        // 持久化父目录中的新目录项：rename 只保证改名操作本身，目录项
        // 掉电不丢仍需 fsync 父目录（Windows 由 MOVEFILE_WRITE_THROUGH 兜底，
        // SyncDir 按平台能力 best-effort）。
        st = fs->SyncDir(parent_dir);
        if (!st.ok()) {
            // 发布已完成但父目录项持久化失败：不得把未完整持久化的结果
            // 报告为成功。检查点尚未向调用方确认，属于本次尝试的产物，
            // 与 tmp 同口径 best-effort 清理（主库数据不受影响）；清理后
            // 目标不存在，同一路径可安全重试。若清理失败残留完整目录，
            // 重试会因目标非空被拒绝——残留本身是可用的完整检查点。
            std::vector<std::string> children;
            if (fs->GetChildren(dir, &children).ok()) {
                for (const auto& name : children) {
                    Status del = fs->DeleteFile(dir + "/" + name);
                    if (!del.ok() && !del.IsNotFound())
                        std::fprintf(stderr, "[Checkpoint] cleanup failed: %s\n",
                            del.ToString().c_str());
                }
            }
            std::error_code ec;
            std::filesystem::remove(dir, ec);
            Status cleanup_sync = fs->SyncDir(parent_dir);
            if (!cleanup_sync.ok())
                std::fprintf(stderr, "[Checkpoint] cleanup directory sync failed: %s\n",
                    cleanup_sync.ToString().c_str());
            return st;
        }
        return Status::OK();
        }
        catch (...) {
            if (published) {
                // rename 之后、父目录同步之前抛异常：已发布目录是本次
                // 未确认的产物，按同一口径 best-effort 清理。
                try {
                    auto cleanup_fs = FileSystem::Default();
                    std::vector<std::string> children;
                    if (cleanup_fs->GetChildren(dir, &children).ok()) {
                        for (const auto& name : children) {
                            try { (void)cleanup_fs->DeleteFile(dir + "/" + name); }
                            catch (...) {}
                        }
                    }
                    try {
                        std::error_code ec;
                        std::filesystem::remove(dir, ec);
                    }
                    catch (...) {}
                    try {
                        std::filesystem::path parent =
                            std::filesystem::path(dir).parent_path();
                        (void)cleanup_fs->SyncDir(
                            parent.empty() ? "." : parent.generic_string());
                    }
                    catch (...) {}
                }
                catch (...) {}
            }
            else if (owns_tmp_directory) {
                // 尽力而为、不分配内存地清理本次尝试创建的临时目录。
                // 已发布的目标在此从不触碰（父目录同步前 owns_tmp_directory 已清除）；
                // 预先存在的空目标目录予以保留。
                try {
                    auto cleanup_fs = FileSystem::Default();
                    std::vector<std::string> children;
                    if (cleanup_fs->GetChildren(tmp, &children).ok()) {
                        for (const auto& name : children) {
                            try { (void)cleanup_fs->DeleteFile(tmp + "/" + name); }
                            catch (...) {}
                        }
                    }
                    try {
                        std::error_code ec;
                        std::filesystem::remove(tmp, ec);
                    }
                    catch (...) {}
                    try {
                        std::filesystem::path parent =
                            std::filesystem::path(dir).parent_path();
                        const Status cleanup_sync = cleanup_fs->SyncDir(
                            parent.empty() ? "." : parent.generic_string());
                        if (!cleanup_sync.ok())
                            std::fprintf(stderr,
                                "[Checkpoint] cleanup directory sync failed: %s\n",
                                cleanup_sync.ToString().c_str());
                    }
                    catch (...) {}
                }
                catch (...) {}
            }
            return Status(Code::kIOError);
        }
    }

    // ============================================================================
    // 后台线程
    // ============================================================================

    // 功能: 后台巡检线程主循环：周期醒来（或被 flush 请求唤醒）做四件事——
    //       兜底调度 flush、补投 compaction、回收无人引用的旧 SuperVersion、
    //       按假阳性窗口调 bloom bits。
    // 原理: 直接投单路径（ScheduleFlushWork 等）是低延迟主路径；本循环是
    //       兜底——失败退避窗口过后的重试、漏通知的补偿都靠它。
    // 线程安全: 单线程（impl_->bg_）；impl_->shutdown_ acquire 读与析构 release 配对。
    // 注意: 循环终止于 impl_->shutdown_；wait_for 超时 bg_interval_ms（默认 50ms）
    //       保证即使无人 notify 也会周期巡检。
    void DB::BackgroundLoop() {
#ifdef LSM_BG_DIAG
        uint64_t bg_iter = 0;
#endif
        while (!impl_->shutdown_.load(std::memory_order_acquire)) {
            try {
            // [BG-DIAG] 临时：巡检迭代计数与归并标志状态.
#ifdef LSM_BG_DIAG
            if ((bg_iter++ % 100) == 0)
                std::fprintf(stderr, "[BG-DIAG] iter=%llu pending=%d inflight=%d\n",
                    (unsigned long long)bg_iter,
                    impl_->compaction_pending_.load(std::memory_order_relaxed) ? 1 : 0,
                    impl_->compaction_inflight_.load(std::memory_order_relaxed) ? 1 : 0);
#endif
            {
                std::unique_lock lk(impl_->background_mu_);
                impl_->background_cv_.wait_for(lk,
                    std::chrono::milliseconds(impl_->opt_.bg_interval_ms), [this] {
                        return impl_->shutdown_.load(std::memory_order_acquire) ||
                            impl_->flush_pending_.load(std::memory_order_acquire);
                    });
                if (impl_->shutdown_.load(std::memory_order_acquire)) break;
                impl_->flush_pending_.store(false, std::memory_order_release);
            }

            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire) ||
                impl_->bg_error_.load(std::memory_order_acquire)) {
                // WR-D6：冻结的维护仍让 RCU 回收继续（读者可能仍持有退役视图），
                // 但停止 flush/compaction 巡检，直到前台排空清除冻结或 DB 重开。
                impl_->version_mgr_.PurgeObsolete();
                continue;
            }
            bool has_immutable = false;
            bool mutable_over_threshold = false;
            {
                std::lock_guard lk(impl_->memtable_mu_);
                has_immutable = !impl_->immutable_mems_.empty();
                // C5: WAL 字节上限与写路径同口径（impl_->wal_ 指针替换受 impl_->write_mu_
                // 独占保护，此处短暂持 impl_->memtable_mu_ 读 BytesWritten 原子值安全）。
                mutable_over_threshold =
                    !impl_->memtable_apply_failed_.load(std::memory_order_acquire) &&
                    impl_->mutable_mem_ &&
                    (impl_->mutable_mem_->Size() >= impl_->opt_.memtable_entries ||
                        impl_->mutable_mem_->Bytes() >= impl_->opt_.memtable_bytes ||
                        (impl_->opt_.max_wal_bytes > 0 && impl_->wal_ &&
                            impl_->wal_->BytesWritten() >= impl_->opt_.max_wal_bytes));
            }

            // 兜底分支: 有积压就补投（in-flight CAS 会自动去重）。
            if (has_immutable || mutable_over_threshold) ScheduleFlushWork();
            // 主动探测压实需求（修复 L0 失控堆积）：旧实现仅在 pending 已置位
            // 时补投，但 pending 在工单开头被清、flush 的 ScheduleCompaction 又
            // 可能因 inflight CAS 失败被吞掉 → L0 超阈值却无人触发归并。这里
            // 每轮用策略探一次当前版本，有可选任务即置 pending 补投，不再依赖
            // 外部置位。探测只读版本快照，与写路径无锁竞争。
            // [BG-DIAG] 临时：无条件输出标志与探测执行情况。
#ifdef LSM_BG_DIAG
            {
                const bool pd = impl_->compaction_pending_.load(std::memory_order_acquire);
                const bool ifl = impl_->compaction_inflight_.load(std::memory_order_acquire);
                if ((bg_iter % 200) == 1)
                    std::fprintf(stderr, "[BG-DIAG] iter=%llu pending=%d inflight=%d probe_will_run=%d\n",
                        (unsigned long long)bg_iter, pd ? 1 : 0, ifl ? 1 : 0,
                        (!pd && !ifl && impl_->policy_) ? 1 : 0);
            }
#endif
            if (!impl_->compaction_pending_.load(std::memory_order_acquire) &&
                !impl_->compaction_inflight_.load(std::memory_order_acquire) && impl_->policy_) {
                Options pick_opt = impl_->opt_;
                // 探测只为判断「有无任务」，用纯累计比（不推进短窗口基线，
                // 避免与 impl_->compaction_mu_ 持有者的 SampleWriteReadRatio 竞争）。
                const uint64_t p = impl_->stats_.puts.load(std::memory_order_relaxed);
                const uint64_t g = impl_->stats_.gets.load(std::memory_order_relaxed);
                pick_opt.observed_write_read_ratio =
                    static_cast<double>(p) / static_cast<double>(g == 0 ? 1 : g);
                pick_opt.disable_intra_l0 =
                    impl_->intra_l0_unproductive_.load(std::memory_order_relaxed);
                auto cur = impl_->versions_.Current();
                auto probe_tasks = cur ? impl_->policy_->PickCompaction(*cur, pick_opt)
                                       : std::vector<CompactionPolicy::Input>{};
                // [BG-DIAG] 临时：逐迭代探测点版本 L0 数与选取结果。
#ifdef LSM_BG_DIAG
                {
                    size_t l0n = (cur && !cur->levels.empty()) ? cur->levels[0].size() : 0;
                    if (l0n >= 4 || (bg_iter % 200) == 1)
                        std::fprintf(stderr, "[BG-DIAG] iter=%llu probe L0=%zu tasks=%zu\n",
                            (unsigned long long)bg_iter, l0n, probe_tasks.size());
                }
#endif
                if (!probe_tasks.empty())
                    impl_->compaction_pending_.store(true, std::memory_order_release);
            }
            if (impl_->compaction_pending_.load(std::memory_order_acquire))
                ScheduleCompactionWork();
            // 回收引用计数归零的旧读视图（读者路径只 Unref 不 delete）。
            impl_->version_mgr_.PurgeObsolete();
            RetuneFilter();
            }
            catch (...) {
                // 维护循环在探测 compaction 策略与调度工作时会分配内存。
                // 内存压力不得从 jthread 逃逸；下一次定时迭代从当前已提交状态重试。
                std::fprintf(stderr,
                    "[lsm] background maintenance iteration failed; retrying later\n");
            }
        }
    }

    // 功能: 生成建 SST 用的选项副本：bloom bits 按目标层档位取值，压缩类型
    //       按分层策略取值（深层用更高压缩率，对标 RocksDB bottommost_compression）。
    // 线程安全: 只读 impl_->opt_ 与原子 tuned_bits（relaxed，调参允许短暂滞后）。
    Options DB::TableBuildOptions(int level) const {
        Options build = impl_->opt_;
        const int tuned = impl_->filter_telemetry_
            ? impl_->filter_telemetry_->tuned_bits.load(std::memory_order_relaxed)
            : impl_->opt_.bloom_bits_per_key;
        if (impl_->filter_policy_)
            build.bloom_bits_per_key = impl_->filter_policy_->BitsForLevel(level, tuned, impl_->opt_);

        // C.5: 分层压缩策略。
        //   use_bottommost_compression=true 时，最底层（Lmax）用
        //   bottommost_compression（推荐 Zstd 极致压缩率），其余层用
        //   compression（推荐 LZ4 保吞吐）；false 时全部层统一用 compression。
        //   分层依据: 深层文件大、写入频率低、读取概率小→高压缩率更省空间；
        //   年轻层写入频繁、读取概率高→快速压缩保吞吐与低延迟。
        //   库缺失时 CompressBlock 内部自动回退 kNone（不压缩），此处不额外处理。
        if (impl_->opt_.use_bottommost_compression && impl_->opt_.bottommost_compression != CompressionType::kNone) {
            // 判定最底层: level >= impl_->opt_.max_levels - 1（max_levels 默认 7 → L6）。
            //   compaction 调用时 level 是目标层号；最底层 = max_levels-1。
            if (level >= impl_->opt_.max_levels - 1) {
                build.compression = impl_->opt_.bottommost_compression;
            }
            // 非最底层保持 build.compression = impl_->opt_.compression（已在 build 副本中）。
        }
        // else: build.compression 已从 impl_->opt_ 拷贝（统一配置）。

        return build;
    }

    // Pimpl getter：原本 db.h 内联，因 Impl 前向声明不完整改到此处实现。
    void DB::SetBackgroundWriteRate(uint64_t bytes_per_sec) {
        impl_->rate_limiter_.SetRate(bytes_per_sec);
    }
    std::string DB::CompactionPolicyName() const { return impl_->policy_->Name(); }
    std::string DB::MemTableTypeName() const { return lsm::MemTableTypeName(impl_->opt_.memtable_type); }
    std::string DB::FilterKindName() const {
        return impl_->filter_policy_ ? impl_->filter_policy_->Name()
                                     : lsm::FilterKindName(impl_->opt_.filter_kind);
    }
    std::string DB::CompactionIOName() const {
        return impl_->compaction_io_ ? impl_->compaction_io_->Name() : std::string{};
    }
    int DB::TunedBloomBits() const {
        return impl_->filter_telemetry_
            ? impl_->filter_telemetry_->tuned_bits.load(std::memory_order_relaxed)
            : impl_->opt_.bloom_bits_per_key;
    }

    // 功能: 按最近假阳性窗口调整 tuned_bits（影响后续新建 SST，不改已有文件）。
    // 线程安全: 后台巡检线程周期调用，也可外部调用；原子读写，无锁。
    void DB::RetuneFilter() {
        if (!impl_->filter_policy_ || !impl_->filter_telemetry_) return;
        const int current = impl_->filter_telemetry_->tuned_bits.load(std::memory_order_relaxed);
        const int next = impl_->filter_policy_->Tune(current, impl_->opt_, *impl_->filter_telemetry_);
        impl_->filter_telemetry_->tuned_bits.store(next, std::memory_order_relaxed);
    }

    namespace {

    // B14: 扫描检查点——取消标志优先于超时。单次块读取/单段 WAL 重放内部
    // 不可抢占，时限是软上限；两者都返回 IOError，不得记成通过。
    Status CheckScanInterrupted(const IntegrityScanOptions& opts,
        std::chrono::steady_clock::time_point deadline) {
        if (opts.cancel && opts.cancel->load(std::memory_order_acquire))
            return Status::IOError("verification interrupted; scan cancelled");
        if (opts.timeout_ms != 0 && std::chrono::steady_clock::now() >= deadline)
            return Status::IOError("verification interrupted; scan timed out");
        return Status::OK();
    }

    // B15: 记录第一错误定位（只记第一处；file 为空表示错误不在具体文件字节上）。
    void RecordIntegrityError(IntegrityReport* report, const Status& st,
        std::string file, uint64_t offset) {
        if (!report || report->first_error_found) return;
        report->first_error_found = true;
        report->first_error_offset = offset;
        report->first_error_file = std::move(file);
        report->first_error_message = st.ToString();
    }

    // 只读核对恢复依赖。调用方已经拒绝 commit 状态不确定。本函数不截断、
    // 不删除、不创建文件。未启用 WAL tracking 时直接失败，避免把“没证明”
    // 记成通过。obsolete generation 不在本次扫描范围内。
    // B14: scan_options/deadline 提供段级检查点；B15: 累加 wal_bytes_scanned
    // 并在 WAL 段错误处记录第一错误文件。
    Status VerifyRecoveryDependencies(const std::string& db_path,
        const VersionSet::RecoveryAnchor& anchor, WalRecoveryMode mode,
        IntegrityReport* report, const IntegrityScanOptions& scan_options,
        std::chrono::steady_clock::time_point deadline) {
        if (!report) return Status::InvalidArgument("null integrity report");
        {
            const Status ist = CheckScanInterrupted(scan_options, deadline);
            if (!ist.ok()) return ist;
        }
        report->manifest_last_sequence = anchor.last_sequence;
        report->external_reference_model_checked = false;
        report->memtable_isolated_checked = false;
        report->obsolete_wal_checked = false;
        if (!anchor.wal_tracking_enabled) {
            return Status::Corruption(
                "recovery integrity cannot be proven: MANIFEST WAL tracking is disabled");
        }

        auto fs = FileSystem::Default();
        const std::string current_path = db_path + "/CURRENT";
        std::string manifest_name;
        {
            std::unique_ptr<RandomAccessFile> current;
            Status st = fs->NewRandomAccessFile(current_path, &current);
            if (!st.ok()) return st;
            const uint64_t size = current->Size();
            if (size == 0 || size > 256)
                return Status::Corruption("bad CURRENT size");
            std::string buf(static_cast<size_t>(size), '\0');
            Slice result;
            st = current->Read(0, size, &result, buf.data());
            if (!st.ok()) return st;
            if (result.size() != size)
                return Status::IOError("short read from CURRENT");
            manifest_name = std::move(buf);
            while (!manifest_name.empty() &&
                (manifest_name.back() == '\n' || manifest_name.back() == '\r'))
                manifest_name.pop_back();
        }
        const std::string expected_manifest =
            "MANIFEST-" + std::to_string(anchor.manifest_number);
        if (manifest_name != expected_manifest) {
            return Status::Corruption(
                "CURRENT does not name the pinned MANIFEST");
        }

        std::unique_ptr<RandomAccessFile> manifest;
        Status st = fs->NewRandomAccessFile(db_path + "/" + expected_manifest, &manifest);
        if (!st.ok())
            return Status::IOError("cannot open pinned MANIFEST: " + st.ToString());
        const uint64_t manifest_size = manifest->Size();
        if (manifest_size < anchor.manifest_bytes) {
            return Status::Corruption(
                "MANIFEST is shorter than its committed length");
        }
        report->manifest_uncommitted_tail_bytes = manifest_size - anchor.manifest_bytes;

        std::vector<std::string> children;
        st = fs->GetChildren(db_path, &children);
        if (!st.ok()) return st;

        struct WalRef {
            uint64_t generation = 0;
            uint32_t segment = 0;
            std::string name;
        };
        std::vector<WalRef> wal_files;
        for (const auto& child : children) {
            WalFileName parsed;
            if (ParseWalName(child, &parsed)) {
                wal_files.push_back({ parsed.generation, parsed.segment, child });
            } else if (child.rfind("WAL-", 0) == 0 && child.size() >= 8 &&
                child.compare(child.size() - 4, 4, ".log") == 0) {
                return Status::Corruption("malformed WAL segment filename: " + child);
            }
        }
        std::sort(wal_files.begin(), wal_files.end(),
            [](const WalRef& a, const WalRef& b) {
                if (a.generation != b.generation) return a.generation < b.generation;
                return a.segment < b.segment;
            });
        for (size_t i = 1; i < wal_files.size(); ++i) {
            if (wal_files[i - 1].generation == wal_files[i].generation &&
                wal_files[i - 1].segment == wal_files[i].segment)
                return Status::Corruption("duplicate WAL generation/segment identity");
        }

        const auto find_wal = [&wal_files](uint64_t generation, uint32_t segment) {
            return std::lower_bound(wal_files.begin(), wal_files.end(),
                std::make_pair(generation, segment),
                [](const WalRef& entry, const std::pair<uint64_t, uint32_t>& key) {
                    if (entry.generation != key.first) return entry.generation < key.first;
                    return entry.segment < key.second;
                });
        };
        const auto file_size_of = [&](const std::string& name, uint64_t* size) -> Status {
            std::unique_ptr<RandomAccessFile> file;
            const Status opened = fs->NewRandomAccessFile(db_path + "/" + name, &file);
            if (opened.IsNotFound()) {
                return Status::IOError(
                    "verification interrupted; required WAL disappeared during the scan: " + name);
            }
            if (!opened.ok()) return opened;
            *size = file->Size();
            return Status::OK();
        };

        bool has_active = false;
        bool generation_span_set = false;
        for (const auto& [generation, state] : anchor.wal_generations) {
            if (state.obsolete) {
                if (generation >= anchor.log_number) {
                    return Status::Corruption(
                        "MANIFEST marks a WAL generation obsolete before replay floor");
                }
                continue;
            }
            has_active = true;
            if (generation < anchor.log_number) {
                return Status::Corruption(
                    "MANIFEST retains an active WAL generation below replay floor");
            }
            if (!generation_span_set) {
                report->wal_generation_low = generation;
                generation_span_set = true;
            }
            report->wal_generation_high = generation;
            for (uint64_t segment = 0;
                segment <= static_cast<uint64_t>(state.highest_segment); ++segment) {
                const Status ist = CheckScanInterrupted(scan_options, deadline);
                if (!ist.ok()) return ist;
                const auto found = find_wal(generation, static_cast<uint32_t>(segment));
                if (found == wal_files.end() || found->generation != generation ||
                    found->segment != segment) {
                    Status err = Status::Corruption(
                        "MANIFEST-tracked WAL generation is missing a published segment");
                    RecordIntegrityError(report, err, {}, 0);
                    return err;
                }
                uint64_t actual_size = 0;
                st = file_size_of(found->name, &actual_size);
                if (!st.ok()) {
                    RecordIntegrityError(report, st, db_path + "/" + found->name, 0);
                    return st;
                }
                const auto boundary = state.durable_segments.find(
                    static_cast<uint32_t>(segment));
                if (boundary != state.durable_segments.end() &&
                    boundary->second.has_durable_boundary &&
                    boundary->second.durable_size > actual_size) {
                    Status err = Status::Corruption(
                        "MANIFEST-tracked WAL is shorter than its durable boundary");
                    RecordIntegrityError(report, err, db_path + "/" + found->name,
                        actual_size);
                    return err;
                }
            }
        }
        if (!has_active) {
            return Status::Corruption(
                "MANIFEST enables WAL tracking but has no active replay generation");
        }

        std::vector<WalRef> replay_files;
        replay_files.reserve(wal_files.size());
        for (const auto& entry : wal_files) {
            const auto tracked = anchor.wal_generations.find(entry.generation);
            bool uncommitted = false;
            if (tracked != anchor.wal_generations.end()) {
                if (tracked->second.obsolete) {
                    replay_files.push_back(entry);
                    continue;
                }
                uncommitted = entry.segment > tracked->second.highest_segment;
            } else {
                uncommitted = entry.generation > anchor.wal_legacy_max_generation &&
                    entry.generation >= anchor.log_number;
            }
            if (!uncommitted) {
                replay_files.push_back(entry);
                continue;
            }
            uint64_t size = 0;
            st = file_size_of(entry.name, &size);
            if (!st.ok()) return st;
            if (size != 0) {
                return Status::Corruption(
                    "nonempty WAL file is not declared by MANIFEST tracking metadata");
            }
        }

        for (size_t first = 0; first < replay_files.size();) {
            size_t last = first + 1;
            while (last < replay_files.size() &&
                replay_files[last].generation == replay_files[first].generation)
                ++last;
            if (replay_files[first].generation >= anchor.log_number) {
                uint64_t expected = 0;
                for (size_t i = first; i < last; ++i) {
                    if (replay_files[i].segment != expected) {
                        return Status::Corruption(
                            "WAL generation has a missing segment; refusing incomplete verification");
                    }
                    if (expected == (std::numeric_limits<uint64_t>::max)()) {
                        return Status::Corruption("WAL segment index space exhausted");
                    }
                    expected = static_cast<uint64_t>(replay_files[i].segment) + 1;
                }
            }
            first = last;
        }

        const bool legacy_wal_exists = std::find(children.begin(), children.end(),
            "wal.log") != children.end();
        if (anchor.log_number != 0 && std::none_of(replay_files.begin(), replay_files.end(),
            [&anchor](const WalRef& entry) { return entry.generation == anchor.log_number; })) {
            return Status::Corruption("MANIFEST references a missing WAL generation");
        }
        if (anchor.log_number == 0 && !legacy_wal_exists &&
            (!replay_files.empty() || anchor.last_sequence != 0)) {
            return Status::Corruption(
                "database is missing its referenced legacy WAL generation");
        }

        struct Replay {
            uint64_t generation = 0;
            uint32_t segment = 0;
            std::string path;
            uint64_t file_size = 0;
            bool has_boundary = false;
            uint64_t durable_size = 0;
            uint64_t durable_last_sequence = 0;
        };
        std::vector<Replay> inputs;
        if (legacy_wal_exists && anchor.log_number == 0) {
            Replay legacy;
            legacy.path = db_path + "/wal.log";
            uint64_t size = 0;
            st = file_size_of("wal.log", &size);
            if (!st.ok()) return st;
            legacy.file_size = size;
            inputs.push_back(std::move(legacy));
        }
        for (const auto& entry : replay_files) {
            if (anchor.log_number != 0 && entry.generation < anchor.log_number) continue;
            Replay input;
            input.generation = entry.generation;
            input.segment = entry.segment;
            input.path = db_path + "/" + entry.name;
            st = file_size_of(entry.name, &input.file_size);
            if (!st.ok()) return st;
            const auto tracked = anchor.wal_generations.find(entry.generation);
            if (tracked != anchor.wal_generations.end() && !tracked->second.obsolete) {
                const auto boundary = tracked->second.durable_segments.find(entry.segment);
                if (boundary != tracked->second.durable_segments.end() &&
                    boundary->second.has_durable_boundary &&
                    boundary->second.durable_size != 0) {
                    input.has_boundary = true;
                    input.durable_size = boundary->second.durable_size;
                    input.durable_last_sequence = boundary->second.last_sequence;
                }
            }
            inputs.push_back(std::move(input));
        }

        std::vector<size_t> later_nonempty(inputs.size() + 1, 0);
        for (size_t i = 0; i < inputs.size(); ++i)
            if (inputs[i].file_size != 0) later_nonempty[i] = 1;
        for (size_t i = inputs.size(); i > 0; --i)
            later_nonempty[i - 1] += later_nonempty[i];

        uint64_t recovered = anchor.last_sequence;
        for (size_t i = 0; i < inputs.size(); ++i) {
            const Replay& input = inputs[i];
            {
                const Status ist = CheckScanInterrupted(scan_options, deadline);
                if (!ist.ok()) return ist;
            }
            if (recovered > kMaxAssignableSequenceNumber) {
                Status err = Status::Corruption("sequence number space exhausted");
                RecordIntegrityError(report, err, input.path, 0);
                return err;
            }
            WAL reader(input.path, false, 1, false, WAL::Tuning{}, true);
            std::vector<WAL::Record> records;
            bool stopped_early = false;
            WalRecoveryMode segment_mode = mode;
            if (segment_mode == WalRecoveryMode::kTolerateCorruptedTail &&
                later_nonempty[i + 1] != 0) {
                segment_mode = WalRecoveryMode::kAbsoluteConsistency;
            }
            st = reader.Recover(recovered, &records, segment_mode, &stopped_early,
                true, input.durable_size, input.durable_last_sequence, true);
            if (!st.ok()) {
                RecordIntegrityError(report, st, input.path, 0);
                return st;
            }
            if (stopped_early && segment_mode == WalRecoveryMode::kPointInTime &&
                later_nonempty[i + 1] != 0) {
                Status err = Status::Corruption(
                    "point-in-time recovery would stop before later nonempty WAL data");
                RecordIntegrityError(report, err, input.path, 0);
                return err;
            }
            if (input.has_boundary) {
                if (input.file_size < input.durable_size) {
                    Status err = Status::Corruption(
                        "MANIFEST-tracked WAL is shorter than its durable boundary");
                    RecordIntegrityError(report, err, input.path, input.file_size);
                    return err;
                }
                report->wal_unconfirmed_bytes += input.file_size - input.durable_size;
            } else {
                report->wal_unconfirmed_bytes += input.file_size;
            }
            for (const auto& record : records) {
                const bool proven = input.has_boundary &&
                    record.sequence <= input.durable_last_sequence;
                if (record.sequence <= anchor.last_sequence) {
                    if (proven) ++report->wal_durable_records;
                    continue;
                }
                if (recovered >= kMaxAssignableSequenceNumber ||
                    record.sequence != recovered + 1) {
                    Status err = Status::Corruption(
                        "WAL sequence gap, duplicate, or unordered sequence detected during verification");
                    RecordIntegrityError(report, err, input.path, 0);
                    return err;
                }
                recovered = record.sequence;
                if (proven) ++report->wal_durable_records;
            }
            ++report->wal_segments_checked;
            report->wal_bytes_scanned += input.file_size;
        }
        return Status::OK();
    }

    bool UserKeyHasPrefix(const std::string& key, const std::string& prefix) {
        return key.size() >= prefix.size() &&
            key.compare(0, prefix.size(), prefix) == 0;
    }

    // 同一快照上的读路径互证。只能发现路径之间的分歧，不能发现它们一起漏键，
    // 也不等价于独立参考模型。按批核对后丢弃键，避免把整库物化进内存。
    // B14: 每 128 键批一个检查点；B15: 批核对成功即累计 keys_crosschecked，
    // 中断时保留已核对的部分进度（不构成全库通过证明）。
    Status CrossCheckPinnedReadPaths(DB& db, IntegrityReport* report,
        const IntegrityScanOptions& scan_options,
        std::chrono::steady_clock::time_point deadline) {
        if (!report) return Status::InvalidArgument("null integrity report");
        {
            const Status ist = CheckScanInterrupted(scan_options, deadline);
            if (!ist.ok()) return ist;
        }
        const auto snapshot = db.GetSnapshot();
        if (!snapshot) return Status::Corruption("snapshot pin failed");
        report->pinned_sequence = snapshot->Sequence();
        auto scan = db.NewIterator(snapshot.get());
        if (!scan) return Status::Corruption("iterator pin failed");
        auto seeker = db.NewIterator(snapshot.get());
        if (!seeker) return Status::Corruption("seek iterator pin failed");

        std::string first_key;
        std::string previous;
        bool have_previous = false;
        uint64_t count = 0;
        std::vector<std::string> batch_keys;
        std::vector<std::string> batch_values;
        batch_keys.reserve(128);
        batch_values.reserve(128);

        const auto flush_batch = [&]() -> Status {
            if (batch_keys.empty()) return Status::OK();
            const Status ist = CheckScanInterrupted(scan_options, deadline);
            if (!ist.ok()) return ist;
            const auto got = db.MultiGet(batch_keys, snapshot.get());
            if (got.size() != batch_keys.size())
                return Status::Corruption("MultiGet returned a different result count");
            for (size_t i = 0; i < batch_keys.size(); ++i) {
                if (!got[i].first.ok() || got[i].second != batch_values[i])
                    return Status::Corruption("MultiGet diverges from the pinned iterator");
                std::string point;
                const Status get = db.Get(batch_keys[i], &point, snapshot.get());
                if (!get.ok() || point != batch_values[i])
                    return Status::Corruption("Get diverges from the pinned iterator");
            }
            report->keys_crosschecked += batch_keys.size();
            batch_keys.clear();
            batch_values.clear();
            return Status::OK();
        };

        scan->SeekToFirst();
        for (; scan->Valid(); scan->Next()) {
            if (!scan->status().ok()) return scan->status();
            const std::string key = scan->Key().ToString();
            const std::string value = scan->Value().ToString();
            if (have_previous && CompareUserKeys(Slice(previous), Slice(key)) >= 0)
                return Status::Corruption("iterator user keys are not strictly increasing");
            if (!have_previous) first_key = key;
            previous = key;
            have_previous = true;
            seeker->Seek(Slice(key));
            if (!seeker->status().ok()) return seeker->status();
            if (!seeker->Valid() || seeker->Key().ToString() != key ||
                seeker->Value().ToString() != value)
                return Status::Corruption("iterator seek diverges from the forward scan");
            batch_keys.push_back(key);
            batch_values.push_back(value);
            if (batch_keys.size() == 128) {
                const Status flushed = flush_batch();
                if (!flushed.ok()) return flushed;
            }
            if (count == std::numeric_limits<uint64_t>::max())
                return Status::Corruption("read-path key count overflow");
            ++count;
        }
        if (!scan->status().ok()) return scan->status();
        {
            const Status flushed = flush_batch();
            if (!flushed.ok()) return flushed;
        }

        if (count == 0) {
            const char* probes[] = { "", "a", "\xff" };
            for (const char* probe : probes) {
                std::string ignored;
                const Status get = db.Get(probe, &ignored, snapshot.get());
                if (get.ok())
                    return Status::Corruption("iterator omitted a visible key");
                if (!get.IsNotFound()) return get;
            }
        } else {
            // 前缀取第一条可见键本身。锁步比较，不保存全库。
            auto full = db.NewIterator(snapshot.get());
            if (!full) return Status::Corruption("prefix cross-check iterator pin failed");
            auto prefixed = db.NewPrefixIterator(first_key, snapshot.get());
            if (!prefixed) return Status::Corruption("prefix iterator pin failed");
            full->SeekToFirst();
            prefixed->SeekToFirst();
            uint64_t prefix_steps = 0;
            for (; full->Valid(); full->Next()) {
                if ((++prefix_steps & 127u) == 0) {
                    const Status ist = CheckScanInterrupted(scan_options, deadline);
                    if (!ist.ok()) return ist;
                }
                if (!full->status().ok()) return full->status();
                const std::string key = full->Key().ToString();
                if (!UserKeyHasPrefix(key, first_key)) continue;
                const std::string value = full->Value().ToString();
                if (!prefixed->status().ok()) return prefixed->status();
                if (!prefixed->Valid() || prefixed->Key().ToString() != key ||
                    prefixed->Value().ToString() != value)
                    return Status::Corruption(
                        "prefix iterator diverges from the pinned full scan");
                prefixed->Next();
            }
            if (!full->status().ok()) return full->status();
            if (!prefixed->status().ok()) return prefixed->status();
            if (prefixed->Valid())
                return Status::Corruption(
                    "prefix iterator diverges from the pinned full scan");
        }

        // keys_crosschecked 已按批累计（B15 部分进度契约）。
        return Status::OK();
    }

    bool SameWalGeneration(const VersionSet::WalGenerationState& a,
        const VersionSet::WalGenerationState& b) {
        if (a.highest_segment != b.highest_segment || a.obsolete != b.obsolete ||
            a.durable_segments.size() != b.durable_segments.size())
            return false;
        for (const auto& [segment, state] : a.durable_segments) {
            const auto found = b.durable_segments.find(segment);
            if (found == b.durable_segments.end() ||
                found->second.has_durable_boundary != state.has_durable_boundary ||
                found->second.durable_size != state.durable_size ||
                found->second.last_sequence != state.last_sequence)
                return false;
        }
        return true;
    }

    // 两次 mu_ 快照不一致时，中间的目录扫描不能被解释成损坏或通过。
    bool SameRecoveryAnchor(const VersionSet::RecoveryAnchor& a,
        const VersionSet::RecoveryAnchor& b) {
        if (a.manifest_number != b.manifest_number ||
            a.manifest_bytes != b.manifest_bytes ||
            a.last_sequence != b.last_sequence ||
            a.log_number != b.log_number ||
            a.wal_tracking_enabled != b.wal_tracking_enabled ||
            a.wal_legacy_max_generation != b.wal_legacy_max_generation ||
            a.wal_generations.size() != b.wal_generations.size())
            return false;
        for (const auto& [generation, state] : a.wal_generations) {
            const auto found = b.wal_generations.find(generation);
            if (found == b.wal_generations.end() ||
                !SameWalGeneration(state, found->second))
                return false;
        }
        return true;
    }

    }  // namespace

    // 对一个不可变 Version 快照的显式 live-SST 扫描。共享 TableReader 所有权
    // 在并发 compaction 移除路径名时保持其 OS 文件句柄/映射存活。未完成的
    // 请求模式不报告为已证明。过期 WAL、隔离的 MemTable oracle 与外部参考模型
    // 明确保持未检查。
    Status DB::VerifyIntegrity(IntegrityReport* report) {
        return VerifyIntegrity(IntegrityMode::kLiveSst, report);
    }

    Status DB::VerifyIntegrity(IntegrityMode mode, IntegrityReport* report) {
        return VerifyIntegrity(mode, report, IntegrityScanOptions{});
    }

    Status DB::VerifyIntegrity(IntegrityMode mode, IntegrityReport* report,
        const IntegrityScanOptions& scan_options) {
        if (mode == IntegrityMode::kNone)
            return Status::InvalidArgument("integrity mode is empty");
        if (impl_->versions_.CommitStateUncertain() ||
            impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("database commit state is uncertain; reopen before verification");

        IntegrityReport result;
        result.modes_requested = static_cast<uint32_t>(mode);
        result.external_reference_model_checked = false;
        result.memtable_isolated_checked = false;
        result.obsolete_wal_checked = false;

        // B14: 软时限。检查点之间的单次块读取/单段 WAL 重放不可抢占。
        const auto deadline = std::chrono::steady_clock::now() +
            std::chrono::milliseconds(scan_options.timeout_ms);
        // B15: 所有失败出口统一记录第一错误并回填部分进度；modes_completed
        // 仍只标记完成模式，部分进度不构成通过证明。
        const auto finish = [&](Status st) {
            if (!st.ok()) RecordIntegrityError(&result, st, {}, 0);
            if (report) *report = result;
            return st;
        };

        {
            const Status ist = CheckScanInterrupted(scan_options, deadline);
            if (!ist.ok()) return finish(ist);
        }

        if (HasIntegrityMode(mode, IntegrityMode::kLiveSst)) {
            const auto version = impl_->versions_.Current();
            if (!version)
                return finish(Status::Corruption("database has no current Version"));
            if (version->level_disjoint.size() < version->levels.size())
                return finish(Status::Corruption("Version level-layout metadata is incomplete"));

            const uint64_t manifest_last_sequence = impl_->versions_.LastSequence();
            result.manifest_last_sequence = manifest_last_sequence;
            // B15: 固定 Version 的身份标识（MANIFEST 文件号 + live 文件总数）。
            result.version_manifest_number =
                impl_->versions_.GetRecoveryAnchor().manifest_number;
            for (const auto& files : version->levels)
                result.version_file_count += files.size();
            std::unordered_set<uint64_t> seen_files;
            for (size_t level = 0; level < version->levels.size(); ++level) {
                const auto& files = version->levels[level];
                for (size_t i = 0; i < files.size(); ++i) {
                    const auto& meta = files[i];
                    {
                        const Status ist = CheckScanInterrupted(scan_options, deadline);
                        if (!ist.ok()) return finish(ist);
                    }
                    const std::string sst_path = impl_->opt_.db_path + "/" +
                        std::to_string(meta.number) + ".sst";
                    // 文件级错误统一带 SST 路径；物理块错误再补块偏移。
                    const auto fail_file = [&](Status st, uint64_t offset = 0) {
                        RecordIntegrityError(&result, st, sst_path, offset);
                        if (report) *report = result;
                        return st;
                    };
                    if (!seen_files.insert(meta.number).second)
                        return fail_file(Status::Corruption(
                            "duplicate SST file number in Version: " +
                            std::to_string(meta.number)));
                    if (!meta.reader)
                        return fail_file(Status::Corruption(
                            "live SST has no TableReader: " + std::to_string(meta.number)));
                    if (meta.reader->FileNumber() != meta.number ||
                        meta.reader->FileSize() != meta.file_size)
                        return fail_file(Status::Corruption(
                            "SST identity/size differs from MANIFEST: " +
                            std::to_string(meta.number)));

                    std::string actual_smallest, actual_largest;
                    uint64_t actual_max_sequence = 0;
                    uint64_t blocks = 0;
                    uint64_t error_offset = 0;
                    Status st = meta.reader->ValidateFullIntegrity(
                        &actual_smallest, &actual_largest, &actual_max_sequence,
                        &blocks, &error_offset);
                    if (!st.ok()) return fail_file(std::move(st), error_offset);
                    if (actual_smallest.empty() || actual_largest.empty() ||
                        meta.smallest_ikey.size() < 8 || meta.largest_ikey.size() < 8)
                        return fail_file(Status::Corruption(
                            "empty or invalid live SST key bounds: " +
                            std::to_string(meta.number)));

                    // MANIFEST 边界可以保守地包含更宽的范围，但绝不能排除任何
                    // 点键、range tombstone 端点或 merge key。Q5 数据/元数据范围
                    // 分离后有效边界 = 数据范围 ∪ meta 范围（meta 经 tag10 单独持久化）。
                    Slice eff_smallest = UserKeyOf(Slice(meta.smallest_ikey));
                    Slice eff_largest = UserKeyOf(Slice(meta.largest_ikey));
                    if (!meta.meta_smallest_user.empty() &&
                        CompareUserKeys(Slice(meta.meta_smallest_user), eff_smallest) < 0)
                        eff_smallest = Slice(meta.meta_smallest_user);
                    if (!meta.meta_largest_user.empty() &&
                        CompareUserKeys(Slice(meta.meta_largest_user), eff_largest) > 0)
                        eff_largest = Slice(meta.meta_largest_user);
                    if (CompareUserKeys(eff_smallest, UserKeyOf(Slice(actual_smallest))) > 0 ||
                        CompareUserKeys(eff_largest, UserKeyOf(Slice(actual_largest))) < 0)
                        return fail_file(Status::Corruption(
                            "SST contents escape MANIFEST key bounds: " +
                            std::to_string(meta.number)));

                    if (meta.has_meta != meta.reader->HasMeta())
                        return fail_file(Status::Corruption(
                            "SST Meta presence differs from Version metadata: " +
                            std::to_string(meta.number)));
                    if (meta.last_sequence != 0 && meta.last_sequence < actual_max_sequence)
                        return fail_file(Status::Corruption(
                            "SST last_sequence is below an on-disk record: " +
                            std::to_string(meta.number)));
                    if (manifest_last_sequence != 0 &&
                        actual_max_sequence > manifest_last_sequence)
                        return fail_file(Status::Corruption(
                            "SST record sequence exceeds MANIFEST LastSequence: " +
                            std::to_string(meta.number)));

                    ++result.sst_files_checked;
                    result.data_blocks_checked += blocks;
                    result.sst_bytes_scanned += meta.file_size;
                    if (meta.has_meta) ++result.meta_sst_files;

                    if (level == 0 && i > 0 &&
                        files[i - 1].number <= meta.number)
                        return fail_file(Status::Corruption(
                            "L0 files are not ordered newest-to-oldest"));
                    if (level > 0 && i > 0 &&
                        CompareInternal(Slice(files[i - 1].smallest_ikey),
                            Slice(meta.smallest_ikey)) > 0)
                        return fail_file(Status::Corruption(
                            "non-L0 files are not ordered by smallest key"));
                }

                std::vector<const Version::FileMeta*> by_key;
                by_key.reserve(files.size());
                for (const auto& file : files) by_key.push_back(&file);
                if (level == 0) {
                    std::sort(by_key.begin(), by_key.end(),
                        [](const auto* a, const auto* b) {
                            return CompareInternal(Slice(a->smallest_ikey),
                                Slice(b->smallest_ikey)) < 0;
                        });
                }
                bool disjoint = true;
                for (size_t i = 1; i < by_key.size(); ++i) {
                    if (CompareUserKeys(
                            UserKeyOf(Slice(by_key[i - 1]->largest_ikey)),
                            UserKeyOf(Slice(by_key[i]->smallest_ikey))) >= 0) {
                        disjoint = false;
                        break;
                    }
                }
                if (version->IsLevelDisjoint(static_cast<int>(level)) != disjoint)
                    return finish(Status::Corruption(
                        "Version level-disjoint cache disagrees with file ranges"));
            }
            result.modes_completed |= static_cast<uint32_t>(IntegrityMode::kLiveSst);
        }

        if (HasIntegrityMode(mode, IntegrityMode::kRecovery)) {
            const auto anchor = impl_->versions_.GetRecoveryAnchor();
            const Status st = VerifyRecoveryDependencies(impl_->opt_.db_path,
                anchor, impl_->opt_.wal_recovery_mode, &result, scan_options, deadline);
            if (st.IsNotFound())
                return finish(Status::IOError(
                    "verification interrupted; a recovery file disappeared during the scan"));
            if (st.IsCorruption() &&
                !SameRecoveryAnchor(anchor, impl_->versions_.GetRecoveryAnchor()))
                return finish(Status::IOError(
                    "verification interrupted; recovery metadata changed during the scan"));
            if (!st.ok()) return finish(st);
            // SST-D1: OK 路径同样必须复核锚点。扫描期间并发提交（WAL durable
            // boundary 推进、MANIFEST 追加/快照切换）会改变恢复元数据；此时本次
            // 扫描结论基于过期锚点，按契约记为"被打断"（IOError），不得记为通过。
            if (!SameRecoveryAnchor(anchor, impl_->versions_.GetRecoveryAnchor()))
                return finish(Status::IOError(
                    "verification interrupted; recovery metadata changed during the scan"));
            result.modes_completed |= static_cast<uint32_t>(IntegrityMode::kRecovery);
        }

        if (HasIntegrityMode(mode, IntegrityMode::kReadPath)) {
            const Status st = CrossCheckPinnedReadPaths(*this, &result,
                scan_options, deadline);
            if (!st.ok()) return finish(st);
            result.modes_completed |= static_cast<uint32_t>(IntegrityMode::kReadPath);
        }

        if (report) *report = result;
        return Status::OK();
    }

    // D.2: 属性字符串接口。纯格式化层，数据全部来自 GetStats 同一快照口径，
    // 保证 dump 与 GetStats 数值一致。未知属性名返回 InvalidArgument。
    Status DB::GetProperty(const std::string& name, std::string* value) const {
        if (!value) return Status::InvalidArgument("null value out-param");
        const Stats s = GetStats();
        char buf[256];
        std::string out;
        auto append_kv = [&out](const char* k, uint64_t v) {
            out += k; out += "="; out += std::to_string(v); out += "\n";
        };
        if (name == "lsm.stats") {
            append_kv("puts", s.puts);
            append_kv("write_calls", s.write_calls);
            append_kv("write_successes", s.write_successes);
            append_kv("write_failures", s.write_failures);
            append_kv("write_error_not_found", s.write_error_not_found);
            append_kv("write_error_corruption", s.write_error_corruption);
            append_kv("write_error_io", s.write_error_io);
            append_kv("write_error_invalid_argument", s.write_error_invalid_argument);
            append_kv("write_error_busy", s.write_error_busy);
            append_kv("gets", s.gets);
            append_kv("flushes", s.flushes);
            append_kv("compactions", s.compactions);
            append_kv("user_write_bytes", s.user_write_bytes);
            append_kv("flush_bytes", s.flush_bytes);
            append_kv("compaction_input_bytes", s.compaction_input_bytes);
            append_kv("compaction_output_bytes", s.compaction_output_bytes);
            append_kv("write_slowdowns", s.write_slowdowns);
            append_kv("write_stops", s.write_stops);
            append_kv("memtable_entries", s.memtable_entries);
            append_kv("immutable_memtables", s.immutable_memtables);
            append_kv("immutable_memtables_peak", s.immutable_memtables_peak);
            append_kv("pending_compaction_bytes", s.pending_compaction_bytes);
            append_kv("block_cache_lookups", s.block_cache_lookups);
            append_kv("block_cache_hits", s.block_cache_hits);
            append_kv("block_cache_misses", s.block_cache_misses);
            append_kv("block_reads", s.block_reads);
            append_kv("filter_false_positives", s.filter_false_positives);
            append_kv("active_snapshots", s.active_snapshots);
        } else if (name == "lsm.level-files") {
            for (size_t i = 0; i < s.level_files.size(); ++i) {
                std::snprintf(buf, sizeof(buf), "L%zu=%zu\n", i, s.level_files[i]);
                out += buf;
            }
        } else if (name == "lsm.level-bytes") {
            for (size_t i = 0; i < s.level_bytes.size(); ++i) {
                std::snprintf(buf, sizeof(buf), "L%zu=%llu\n", i,
                    (unsigned long long)s.level_bytes[i]);
                out += buf;
            }
        } else if (name == "lsm.write-path") {
            const auto& wp = s.write_path;
            // 不输出阶段百分比：WAL Append 与其 queue/encode/append/Sync 子项、
            // Flush/Compaction 父子阶段以及并行任务可能重叠，不能构造一个可加总分母。
            out += "schema=6 units=ns counters=since_open validity=explicit timing=overlap-aware\n";
            out += "snapshot_consistency=weak\nattribution=overlapping_not_additive\n";
            append_kv("write_path_stats_enabled", s.write_path_stats_enabled ? 1 : 0);
            append_kv("write_path_timing_sample_interval", wp.write_latency.sampling_interval);
            append_kv("write_path_timing_sampled_writes", wp.write_latency.count);
            append_kv("write_path_timing_eligible_writes", wp.write_latency.eligible_count);
            append_kv("capacity_wait_ns", wp.capacity_wait_ns);
            append_kv("write_lock_wait_ns", wp.write_lock_wait_ns);
            append_kv("wal_append_total_inclusive_ns", wp.wal_append_ns);
            append_kv("background_flush_ns", wp.background_flush_ns);
            append_kv("flush_mutex_wait_ns", wp.flush_mutex_wait_ns);
            append_kv("flush_mutex_hold_ns", wp.flush_mutex_hold_ns);
            append_kv("compaction_mutex_wait_ns", wp.compaction_mutex_wait_ns);
            append_kv("immutable_publish_ns", wp.immutable_publish_ns);
            append_kv("compaction_lock_hold_ns", wp.compaction_lock_hold_ns);
            append_kv("write_lock_hold_est_available", wp.write_lock_hold.EstimatedTotalNsAvailable() ? 1 : 0);
            append_kv("write_lock_hold_est_ns", wp.write_lock_hold.EstimatedTotalNsAvailable()
                ? wp.write_lock_hold.EstimatedTotalNs() : 0);
            append_kv("memtable_lock_hold_est_available", wp.memtable_lock_hold.EstimatedTotalNsAvailable() ? 1 : 0);
            append_kv("memtable_lock_hold_est_ns", wp.memtable_lock_hold.EstimatedTotalNsAvailable()
                ? wp.memtable_lock_hold.EstimatedTotalNs() : 0);
            append_kv("completion_lock_hold_est_available", wp.completion_lock_hold.EstimatedTotalNsAvailable() ? 1 : 0);
            append_kv("completion_lock_hold_est_ns", wp.completion_lock_hold.EstimatedTotalNsAvailable()
                ? wp.completion_lock_hold.EstimatedTotalNs() : 0);
            append_kv("wal_mutex_wait_ns", wp.wal_mutex_wait_ns);
            append_kv("wal_follower_cv_wait_ns", wp.wal_queue_wait_ns);
            append_kv("wal_ticket_order_wait_ns", wp.wal_ticket_wait_ns);
            append_kv("wal_cas_batch_completion_wait_inclusive_ns",
                wp.wal_cas_completion_wait_ns);
            append_kv("wal_group_commit_wait_ns", wp.wal_group_commit_wait.total_ns);
            append_kv("wal_cas_batch_wait_ns", wp.wal_cas_batch_wait.total_ns);
            append_kv("wal_cas_batch_adaptive_skips", wp.wal_cas_batch_adaptive_skips);
            append_kv("wal_encode_ns", wp.wal_encode.total_ns);
            append_kv("wal_append_io_ns", wp.wal_append_io_ns);
            append_kv("wal_append_io_calls", wp.wal_append_io_calls);
            append_kv("wal_flush_to_os_ns", wp.wal_flush_to_os_ns);
            append_kv("wal_flush_to_os_calls", wp.wal_flush_to_os_calls);
            append_kv("wal_sync_ns", wp.wal_sync_ns);
            append_kv("wal_sync_calls", wp.wal_sync_calls);
            append_kv("wal_metadata_commit_ns", wp.wal_metadata_commit.total_ns);
            append_kv("wal_manifest_outstanding_descriptors", wp.wal_manifest_outstanding_descriptors);
            append_kv("wal_manifest_outstanding_bytes", wp.wal_manifest_outstanding_bytes);
            append_kv("wal_manifest_queued_descriptors", wp.wal_manifest_queued_descriptors);
            append_kv("wal_manifest_inflight_descriptors", wp.wal_manifest_inflight_descriptors);
            append_kv("wal_manifest_peak_outstanding_descriptors", wp.wal_manifest_peak_outstanding_descriptors);
            append_kv("wal_manifest_peak_outstanding_bytes", wp.wal_manifest_peak_outstanding_bytes);
            append_kv("wal_manifest_boundary_batches", wp.wal_manifest_boundary_batches);
            append_kv("wal_manifest_boundary_descriptors", wp.wal_manifest_boundary_descriptors);
            append_kv("wal_manifest_batched_descriptors", wp.wal_manifest_batched_descriptors);
            append_kv("wal_manifest_batch_limit_descriptors", wp.wal_manifest_batch_limit_descriptors);
            append_kv("wal_manifest_max_batch_descriptors", wp.wal_manifest_max_batch_descriptors);
            append_kv("wal_manifest_boundary_batch_failures", wp.wal_manifest_boundary_batch_failures);
            append_kv("wal_manifest_edit_attempts", wp.wal_manifest_edit_attempts);
            append_kv("wal_manifest_edit_successes", wp.wal_manifest_edit_successes);
            append_kv("wal_manifest_edit_failures", wp.wal_manifest_edit_failures);
            append_kv("wal_manifest_noop_batches", wp.wal_manifest_noop_batches);
            append_kv("wal_manifest_batch_wait_us", wp.wal_manifest_batch_wait_us);
            append_kv("wal_manifest_batch_wait_calls", wp.wal_manifest_batch_wait_calls);
            append_kv("wal_manifest_batch_wait_timeouts", wp.wal_manifest_batch_wait_timeouts);
            append_kv("wal_manifest_batch_wait_ns", wp.wal_manifest_batch_wait_ns);
            append_kv("memtable_lock_wait_ns", wp.memtable_lock_wait_ns);
            append_kv("memtable_add_ns", wp.memtable_add_ns);
            append_kv("rotation_ns", wp.rotation_ns);
            auto append_duration = [&](const char* prefix,
                const DurationSnapshot& duration) {
                std::string calls(prefix); calls += "_calls";
                std::string total(prefix); total += "_total_ns";
                std::string maximum(prefix); maximum += "_max_ns";
                // 兼容保留旧键；明确标注原始累计值只覆盖实际采样事件，
                // 避免将 sampled total 误读为所有 eligible 阶段的总耗时。
                append_kv(calls.c_str(), duration.calls);
                append_kv(total.c_str(), duration.total_ns);
                append_kv(maximum.c_str(), duration.max_ns);
                append_kv((std::string(prefix) + "_sampled_calls").c_str(), duration.calls);
                append_kv((std::string(prefix) + "_sampled_total_ns").c_str(), duration.total_ns);
                append_kv((std::string(prefix) + "_sampled_max_ns").c_str(), duration.max_ns);
                append_kv((std::string(prefix) + "_eligible_calls").c_str(),
                    duration.eligible_calls);
                append_kv((std::string(prefix) + "_sampling_interval").c_str(),
                    duration.sampling_interval);
                const bool sampled_avg_available = duration.calls != 0 &&
                    !duration.total_ns_overflow && !duration.calls_overflow;
                append_kv((std::string(prefix) + "_sampled_avg_available").c_str(),
                    sampled_avg_available ? 1 : 0);
                std::snprintf(buf, sizeof(buf), "%s_sampled_avg_ns=%.3f\n",
                    prefix, sampled_avg_available
                        ? static_cast<double>(duration.total_ns) /
                            static_cast<double>(duration.calls)
                        : 0.0);
                out += buf;
                append_kv((std::string(prefix) + "_sampled_total_overflow").c_str(),
                    duration.total_ns_overflow ? 1 : 0);
                append_kv((std::string(prefix) + "_sampled_calls_overflow").c_str(),
                    duration.calls_overflow ? 1 : 0);
                append_kv((std::string(prefix) + "_eligible_calls_overflow").c_str(),
                    duration.eligible_calls_overflow ? 1 : 0);
                append_kv((std::string(prefix) + "_mixed_sampling_intervals").c_str(),
                    duration.mixed_sampling_intervals ? 1 : 0);
                append_kv((std::string(prefix) + "_weakly_consistent").c_str(),
                    duration.weakly_consistent ? 1 : 0);
                const bool estimate_available = duration.EstimatedTotalNsAvailable();
                append_kv((std::string(prefix) + "_estimated_total_ns_available").c_str(),
                    estimate_available ? 1 : 0);
                append_kv((std::string(prefix) + "_estimated_total_ns").c_str(),
                    estimate_available ? duration.EstimatedTotalNs() : 0);
            };
            // 写路径各阶段分别输出 eligible/sample 分母和估算累计值。
            append_duration("capacity_wait", wp.capacity_wait);
            append_duration("write_lock_wait", wp.write_lock_wait);
            append_duration("wal_append_total_inclusive", wp.wal_append);
            append_duration("memtable_lock_wait", wp.memtable_lock_wait);
            append_duration("memtable_add", wp.memtable_add);
            append_duration("rotation", wp.rotation);
            append_duration("wal_group_commit_wait", wp.wal_group_commit_wait);
            append_duration("wal_cas_batch_wait", wp.wal_cas_batch_wait);
            append_duration("wal_encode", wp.wal_encode);
            append_duration("wal_metadata_commit", wp.wal_metadata_commit);
            append_duration("flush_builder_open", wp.flush_builder_open);
            append_duration("flush_iterate_add", wp.flush_iterate_add);
            append_duration("flush_finish", wp.flush_finish);
            append_duration("flush_file_sync", wp.flush_file_sync);
            append_duration("flush_directory_sync", wp.flush_directory_sync);
            append_duration("flush_reader_open", wp.flush_reader_open);
            append_duration("flush_manifest_commit", wp.flush_manifest_commit);
            append_duration("flush_publish", wp.flush_publish);
            append_duration("flush_reclaim", wp.flush_reclaim);
            append_duration("compaction_plan", wp.compaction_plan);
            append_duration("compaction_prepare", wp.compaction_prepare);
            append_duration("compaction_run_task_inclusive", wp.compaction_run);
            append_duration("compaction_input_read", wp.compaction_input_read);
            append_duration("compaction_merge_pipeline_inclusive", wp.compaction_merge_pipeline);
            append_duration("compaction_output_open", wp.compaction_output_open);
            append_duration("compaction_output_build", wp.compaction_output_build);
            append_duration("compaction_output_finish", wp.compaction_output_finish);
            append_duration("compaction_output_sync", wp.compaction_output_sync);
            append_duration("compaction_commit_inclusive", wp.compaction_commit);
            append_duration("compaction_directory_sync", wp.compaction_directory_sync);
            append_duration("compaction_reader_open", wp.compaction_reader_open);
            append_duration("compaction_manifest_commit", wp.compaction_manifest_commit);
            append_duration("compaction_reclaim", wp.compaction_reclaim);
            append_duration("checkpoint_gate_wait", wp.checkpoint_gate_wait);
            append_duration("completion_prepare", wp.completion_prepare);
            append_duration("completion_publish", wp.completion_publish);
            append_duration("completion_lock_wait", wp.completion_lock_wait);
            append_duration("write_batch_accounting", wp.write_batch_accounting);
            append_duration("read_your_writes_publish", wp.read_your_writes_publish);
            append_duration("memtable_key_encode", wp.memtable_key_encode);
            append_duration("memtable_shard_lock_wait", wp.memtable_shard_lock_wait);
            append_duration("memtable_skiplist_search", wp.memtable_skiplist_search);
            append_duration("memtable_skiplist_node_create", wp.memtable_skiplist_node_create);
            append_duration("memtable_skiplist_node_link", wp.memtable_skiplist_node_link);
            append_duration("memtable_skiplist_random_height", wp.memtable_skiplist_random_height);
            append_duration("memtable_skiplist_node_initialize", wp.memtable_skiplist_node_initialize);
            append_duration("memtable_skiplist_node_copy", wp.memtable_skiplist_node_copy);
            append_duration("memtable_skiplist_accounting", wp.memtable_skiplist_accounting);
            append_duration("memtable_arena_fast_allocate", wp.memtable_arena_fast_allocate);
            append_duration("memtable_arena_standard_block_allocate", wp.memtable_arena_standard_block_allocate);
            append_duration("memtable_arena_large_object_allocate", wp.memtable_arena_large_object_allocate);
            append_duration("memtable_flat_chunk_allocate", wp.memtable_flat_chunk_allocate);
            append_duration("memtable_meta_lock_wait", wp.memtable_meta_lock_wait);
            append_duration("memtable_meta_append", wp.memtable_meta_append);
            append_duration("memtable_flat_record_append", wp.memtable_flat_record_append);
            append_duration("memtable_flat_run_merge", wp.memtable_flat_run_merge);
            append_duration("memtable_flat_snapshot_publish", wp.memtable_flat_snapshot_publish);
            append_duration("memtable_flat_index_accounting", wp.memtable_flat_index_accounting);
            append_duration("rotation_lock_wait", wp.rotation_lock_wait);
            append_duration("rotation_prepare", wp.rotation_prepare);
            append_duration("rotation_commit", wp.rotation_commit);
            append_duration("flush_schedule_submit", wp.flush_schedule_submit);
            append_duration("compaction_schedule_submit", wp.compaction_schedule_submit);
            append_duration("wal_cas_node_acquire", wp.wal_cas_node_acquire);
            append_duration("wal_cas_node_recycle", wp.wal_cas_node_recycle);
            append_duration("wal_cas_enqueue_reserve", wp.wal_cas_enqueue_reserve);
            append_duration("wal_cas_enqueue_link", wp.wal_cas_enqueue_link);
            append_duration("wal_cas_queue_drain", wp.wal_cas_queue_drain);
            append_duration("wal_cas_batch_assemble", wp.wal_cas_batch_assemble);
            append_duration("wal_io_mutex_wait", wp.wal_io_mutex_wait);
            append_duration("wal_batch_buffer_build", wp.wal_batch_buffer_build);
            append_duration("wal_prepare_write", wp.wal_prepare_write);
            append_duration("wal_durable_boundary", wp.wal_durable_boundary);
            append_duration("capacity_fast_check", wp.capacity_fast_check);
            append_duration("capacity_stop_wait", wp.capacity_stop_wait);
            append_duration("capacity_slowdown_wait", wp.capacity_slowdown_wait);
            append_duration("capacity_compaction_backlog_wait", wp.capacity_compaction_backlog_wait);
            append_duration("capacity_mutex_wait", wp.capacity_mutex_wait);
            append_duration("capacity_recheck_lock_wait", wp.capacity_recheck_lock_wait);
            append_duration("completion_prepare_lock_wait", wp.completion_prepare_lock_wait);
            append_duration("completion_prepare_reserve", wp.completion_prepare_reserve);
            append_duration("completion_range_update", wp.completion_range_update);
            append_duration("ryw_cache_miss_lock_wait", wp.ryw_cache_miss_lock_wait);
            append_duration("rotation_write_lock_wait", wp.rotation_write_lock_wait);
            append_duration("rotation_memtable_lock_wait", wp.rotation_memtable_lock_wait);
            append_duration("rotation_file_number_lock_wait", wp.rotation_file_number_lock_wait);
            append_duration("memtable_global_accounting", wp.memtable_global_accounting);
            append_duration("memtable_flat_global_accounting", wp.memtable_flat_global_accounting);
            append_duration("write_commit_accounting", wp.write_commit_accounting);
            append_duration("wal_cas_hole_wait", wp.wal_cas_hole_wait);
            append_duration("write_lock_hold", wp.write_lock_hold);
            append_duration("memtable_lock_hold", wp.memtable_lock_hold);
            append_duration("completion_lock_hold", wp.completion_lock_hold);
            append_kv("write_latency_eligible", wp.write_latency.eligible_count);
            append_kv("write_latency_sampled", wp.write_latency.count);
            append_kv("write_latency_sampling_interval", wp.write_latency.sampling_interval);
            append_kv("flush_latency_eligible", wp.flush_latency.eligible_count);
            append_kv("flush_latency_sampled", wp.flush_latency.count);
            append_kv("flush_latency_sampling_interval", wp.flush_latency.sampling_interval);
            append_kv("flush_build_latency_eligible", wp.flush_build_latency.eligible_count);
            append_kv("flush_build_latency_sampled", wp.flush_build_latency.count);
            append_kv("flush_build_latency_sampling_interval", wp.flush_build_latency.sampling_interval);
            append_kv("compaction_latency_eligible", wp.compaction_latency.eligible_count);
            append_kv("compaction_latency_sampled", wp.compaction_latency.count);
            append_kv("compaction_latency_sampling_interval", wp.compaction_latency.sampling_interval);
            auto append_percentile = [&](const char* name,
                const LatencyHistogramSnapshot& histogram, double percentile) {
                // GetProperty 的源快照来自默认 GetStats()，始终弱一致。
                // 桶与 count 即使在某一瞬间恰好相等，也不能据此声称分位数可用；
                // 只有经过生产者静止边界验证的快照才能对外发布 P50/P95/P99。
                const auto bounds =
                    (!histogram.weakly_consistent && histogram.quiescent_snapshot)
                    ? histogram.PercentileBounds(percentile)
                    : LatencyPercentileBounds{};
                const std::string prefix(name);
                append_kv((prefix + "_available").c_str(), bounds.available ? 1 : 0);
                append_kv((prefix + "_rank").c_str(), bounds.rank);
                append_kv((prefix + "_lower_ns").c_str(), bounds.lower_bound_ns);
                append_kv((prefix + "_upper_ns").c_str(), bounds.upper_bound_ns);
            };
            auto append_sampling_ratio = [&](const char* name,
                const LatencyHistogramSnapshot& histogram) {
                const bool available = histogram.ObservedSamplingRatioAvailable();
                append_kv((std::string(name) + "_available").c_str(), available ? 1 : 0);
                std::snprintf(buf, sizeof(buf), "%s=%.6f\n",
                    name, available ? histogram.ObservedSamplingRatio() : 0.0);
                out += buf;
            };
            // GetProperty 使用 weak snapshot；分片 eligible/sample 不是原子同刻快照，
            // 因此保留旧 ratio 键，但不可用时输出 0 并附带 *_available=0。
            append_sampling_ratio("write_latency_sampling_ratio", wp.write_latency);
            append_sampling_ratio("flush_latency_sampling_ratio", wp.flush_latency);
            append_sampling_ratio("flush_build_latency_sampling_ratio", wp.flush_build_latency);
            append_sampling_ratio("compaction_latency_sampling_ratio", wp.compaction_latency);
            append_percentile("write_latency_p50_approx", wp.write_latency, 50);
            append_percentile("write_latency_p95_approx", wp.write_latency, 95);
            append_percentile("write_latency_p99_approx", wp.write_latency, 99);
            append_percentile("flush_latency_p95_approx", wp.flush_latency, 95);
            append_percentile("flush_build_latency_p95_approx", wp.flush_build_latency, 95);
            append_percentile("compaction_latency_p95_approx", wp.compaction_latency, 95);
            append_kv("background_flushes", wp.background_flushes);
        } else if (name == "lsm.compaction") {
            append_kv("user_write_bytes", s.user_write_bytes);
            append_kv("flush_sst_bytes", s.flush_bytes);
            append_kv("compaction_input_bytes", s.compaction_input_bytes);
            append_kv("compaction_output_bytes", s.compaction_output_bytes);
            const double user_bytes = static_cast<double>(s.user_write_bytes);
            const double compaction_output_per_user_byte = user_bytes > 0.0
                ? static_cast<double>(s.compaction_output_bytes) / user_bytes : 0.0;
            const double sst_write_amplification = user_bytes > 0.0
                ? (static_cast<double>(s.flush_bytes) + static_cast<double>(s.compaction_output_bytes))
                    / user_bytes : 0.0;
            std::snprintf(buf, sizeof(buf),
                "compaction_output_per_user_byte=%.3f\n"
                "sst_write_amplification=%.3f\n"
                "write_amplification=%.3f\n",
                compaction_output_per_user_byte, sst_write_amplification, sst_write_amplification);
            out += buf;
            append_kv("conflict_candidates", s.compaction_conflict_candidates);
            append_kv("conflict_blocked", s.compaction_conflict_blocked);
            for (size_t i = 0; i < s.compaction_tasks_by_level.size(); ++i) {
                if (s.compaction_tasks_by_level[i] == 0) continue;
                std::snprintf(buf, sizeof(buf), "L%zu_out_bytes=%llu\nL%zu_tasks=%llu\n",
                    i, (unsigned long long)s.compaction_output_by_level[i],
                    i, (unsigned long long)s.compaction_tasks_by_level[i]);
                out += buf;
            }
        } else if (name == "lsm.pending") {
            out += "schema=3 units=ns counters=since_open validity=explicit timing=overlap-aware\n";
            out += "snapshot_consistency=weak\n";
            append_kv("write_path_stats_enabled", s.write_path_stats_enabled ? 1 : 0);
            append_kv("pending_compaction_bytes", s.pending_compaction_bytes);
            append_kv("write_stops", s.write_stops);
            append_kv("flush_queued_tasks", s.flush_queued_tasks);
            append_kv("flush_backlog_queued_plus_running", s.flush_backlog_depth);
            append_kv("compaction_queued_tasks", s.compaction_queued_tasks);
            append_kv("compaction_backlog_queued_plus_running", s.compaction_backlog_depth);
            append_kv("flush_tasks_submitted", s.flush_tasks_submitted);
            append_kv("flush_tasks_started", s.flush_tasks_started);
            append_kv("flush_tasks_completed", s.scheduler_flush_tasks);
            append_kv("flush_tasks_running", s.flush_tasks_inflight);
            append_kv("flush_queue_wait_ns", s.flush_queue_wait_ns);
            append_kv("flush_task_run_ns", s.flush_task_run_ns);
            append_kv("flush_queue_oldest_age_ns", s.flush_queue_oldest_age_ns);
            append_kv("flush_inflight_oldest_age_ns", s.flush_inflight_oldest_age_ns);
            append_kv("compaction_tasks_submitted", s.compaction_tasks_submitted);
            append_kv("compaction_tasks_started", s.compaction_tasks_started);
            append_kv("compaction_tasks_completed", s.scheduler_compaction_tasks);
            append_kv("compaction_tasks_running", s.compaction_tasks_inflight);
            append_kv("compaction_queue_wait_ns", s.compaction_queue_wait_ns);
            append_kv("compaction_task_run_ns", s.compaction_task_run_ns);
            append_kv("compaction_queue_oldest_age_ns", s.compaction_queue_oldest_age_ns);
            append_kv("compaction_inflight_oldest_age_ns", s.compaction_inflight_oldest_age_ns);
        } else {
            return Status::InvalidArgument("unknown property: " + name);
        }
        *value = std::move(out);
        return Status::OK();
    }

    // D.1: 事件日志分发。回调优先 → 文件 → stderr（改造前行为）。
    // 仅事件点调用；msg 已含上下文，这里统一加 [lsm][级别] 前缀（回调除外，
    // 回调收原始 msg 自行格式化）。线程安全：FileLogger 内部互斥，回调方自保。
    void DB::LogEvent(LogLevel level, const std::string& msg) const {
        if (impl_->opt_.logger) { impl_->opt_.logger(level, msg); return; }
        if (impl_->file_logger_) { impl_->file_logger_->Log(level, msg); return; }
        std::fprintf(stderr, "[lsm][%s] %s\n", LogLevelName(level), msg.c_str());
    }

    // D.3: 后台错误通知。记 ERROR 日志 + 调回调（若设）。本函数只作观测
    // 分发，不改变保护态——WR-D6 粘滞拒写（bg_error_）由各失败点调用方
    // 置位/清除；commit_state_uncertain 由 VersionSet 独立维护。回调契约
    // 见 options.h（回调内禁止再入 DB 写接口）。
    void DB::NotifyBackgroundError(const Status& st) const noexcept {
        try {
            LogEvent(LogLevel::kError, st.ToString());
        }
        catch (...) {
            std::fprintf(stderr, "[lsm] background error logging failed\n");
        }
        try {
            if (impl_->opt_.background_error_handler)
                impl_->opt_.background_error_handler(st);
        }
        catch (...) {
            // 用户提供的观察者绝不能经线程池工作者展开异常。
            std::fprintf(stderr, "[lsm] background error handler threw\n");
        }
    }

    // 功能: 汇总一份统计快照（计数器、写路径分段耗时、层级布局、缓存/过滤器
    //       遥测、调度队列深度），供基准与观测使用。
    // 原理: 各计数器独立 relaxed 读——快照允许字段间瞬时不一致（观测用途，
    //       不参与正确性判定），换取零锁开销；只有 WAL 统计与 memtable 状态
    //       需要短暂持锁读一致值。
    // 线程安全: const 可并发；impl_->stats_ 与 EngineCounters 均为 atomic。
    // 注意: WAL 累计 = 已轮转 WAL 的转存值 + 当前活动 WAL 的实时值，
    //       两段相加才是全量（轮转时会转存，见 RotateMemtable）。
    Stats DB::GetStats() const { return GetStats(false); }

    Stats DB::GetStats(bool quiescent_snapshot) const {
        // 静止标记由调用方承担；本函数不暂停 DB/WAL 工作线程。
        const auto snapshot_metrics = [quiescent_snapshot](const auto& counter) {
            return quiescent_snapshot ? counter.SnapshotQuiescent() : counter.Snapshot();
        };
        Stats s;
        s.write_path_stats_enabled = impl_->opt_.collect_write_path_stats;
        s.puts = impl_->stats_.puts.load(std::memory_order_relaxed);
        s.write_calls = impl_->stats_.write_calls.load(std::memory_order_relaxed);
        s.write_successes = impl_->stats_.write_successes.load(std::memory_order_relaxed);
        s.write_failures = impl_->stats_.write_failures.load(std::memory_order_relaxed);
        s.write_error_not_found = impl_->stats_.write_error_not_found.load(std::memory_order_relaxed);
        s.write_error_corruption = impl_->stats_.write_error_corruption.load(std::memory_order_relaxed);
        s.write_error_io = impl_->stats_.write_error_io.load(std::memory_order_relaxed);
        s.write_error_invalid_argument = impl_->stats_.write_error_invalid_argument.load(std::memory_order_relaxed);
        s.write_error_busy = impl_->stats_.write_error_busy.load(std::memory_order_relaxed);
        s.gets = impl_->stats_.gets.load(std::memory_order_relaxed);
        s.flushes = impl_->stats_.flushes.load(std::memory_order_relaxed);
        s.compactions = impl_->stats_.compactions.load(std::memory_order_relaxed);
        s.write_slowdowns = impl_->stats_.write_slowdowns.load(std::memory_order_relaxed);
        s.write_stops = impl_->stats_.write_stops.load(std::memory_order_relaxed);
        s.immutable_memtables_peak = impl_->stats_.immutable_memtables_peak.load(
            std::memory_order_relaxed);
        s.write_path.capacity_wait = snapshot_metrics(impl_->stats_.capacity_wait);
        s.write_path.capacity_mutex_wait = snapshot_metrics(impl_->stats_.capacity_mutex_wait);
        s.write_path.capacity_recheck_lock_wait = snapshot_metrics(impl_->stats_.capacity_recheck_lock_wait);
        // 普通 GetStats() 返回 weakly-consistent 快照；不可外推时快捷 _ns 字段为 0 占位。
        // 调用方应检查对应 DurationSnapshot::EstimatedTotalNsAvailable()，不能将 0 当真值。
        s.write_path.capacity_wait_ns = s.write_path.capacity_wait.EstimatedTotalNsAvailable()
            ? s.write_path.capacity_wait.EstimatedTotalNs() : 0;
        s.write_path.write_lock_wait = snapshot_metrics(impl_->stats_.write_lock_wait);
        s.write_path.write_lock_hold = snapshot_metrics(impl_->stats_.write_lock_hold);
        s.write_path.memtable_lock_hold = snapshot_metrics(impl_->stats_.memtable_lock_hold);
        s.write_path.completion_lock_hold = snapshot_metrics(impl_->stats_.completion_lock_hold);
        s.write_path.write_lock_wait_ns = s.write_path.write_lock_wait.EstimatedTotalNsAvailable()
            ? s.write_path.write_lock_wait.EstimatedTotalNs() : 0;
        s.write_path.wal_append = snapshot_metrics(impl_->stats_.wal_append);
        s.write_path.wal_append_ns = s.write_path.wal_append.EstimatedTotalNsAvailable()
            ? s.write_path.wal_append.EstimatedTotalNs() : 0;
        s.write_path.memtable_lock_wait = snapshot_metrics(impl_->stats_.memtable_lock_wait);
        s.write_path.memtable_lock_wait_ns = s.write_path.memtable_lock_wait.EstimatedTotalNsAvailable()
            ? s.write_path.memtable_lock_wait.EstimatedTotalNs() : 0;
        s.write_path.memtable_add = snapshot_metrics(impl_->stats_.memtable_add);
        s.write_path.memtable_add_ns = s.write_path.memtable_add.EstimatedTotalNsAvailable()
            ? s.write_path.memtable_add.EstimatedTotalNs() : 0;
        s.write_path.rotation = snapshot_metrics(impl_->stats_.rotation);
        s.write_path.rotation_ns = s.write_path.rotation.EstimatedTotalNsAvailable()
            ? s.write_path.rotation.EstimatedTotalNs() : 0;
        s.write_path.checkpoint_gate_wait = snapshot_metrics(impl_->stats_.checkpoint_gate_wait);
        s.write_path.completion_prepare = snapshot_metrics(impl_->stats_.completion_prepare);
        s.write_path.completion_prepare_lock_wait = snapshot_metrics(impl_->stats_.completion_prepare_lock_wait);
        s.write_path.completion_prepare_reserve = snapshot_metrics(impl_->stats_.completion_prepare_reserve);
        s.write_path.completion_publish = snapshot_metrics(impl_->stats_.completion_publish);
        s.write_path.completion_range_update = snapshot_metrics(impl_->stats_.completion_range_update);
        s.write_path.ryw_cache_miss_lock_wait = snapshot_metrics(impl_->stats_.ryw_cache_miss_lock_wait);
        s.write_path.completion_lock_wait = snapshot_metrics(impl_->stats_.completion_lock_wait);
        s.write_path.write_batch_accounting = snapshot_metrics(impl_->stats_.write_batch_accounting);
        s.write_path.read_your_writes_publish = snapshot_metrics(impl_->stats_.read_your_writes_publish);
        s.write_path.memtable_key_encode = snapshot_metrics(impl_->stats_.memtable_key_encode);
        s.write_path.memtable_shard_lock_wait = snapshot_metrics(impl_->stats_.memtable_shard_lock_wait);
        s.write_path.memtable_skiplist_search = snapshot_metrics(impl_->stats_.memtable_skiplist_search);
        s.write_path.memtable_skiplist_node_create = snapshot_metrics(impl_->stats_.memtable_skiplist_node_create);
        s.write_path.memtable_skiplist_node_link = snapshot_metrics(impl_->stats_.memtable_skiplist_node_link);
        s.write_path.memtable_skiplist_random_height = snapshot_metrics(impl_->stats_.memtable_skiplist_random_height);
        s.write_path.memtable_skiplist_node_initialize = snapshot_metrics(impl_->stats_.memtable_skiplist_node_initialize);
        s.write_path.memtable_skiplist_node_copy = snapshot_metrics(impl_->stats_.memtable_skiplist_node_copy);
        s.write_path.memtable_skiplist_accounting = snapshot_metrics(impl_->stats_.memtable_skiplist_accounting);
        s.write_path.memtable_arena_fast_allocate = snapshot_metrics(impl_->stats_.memtable_arena_fast_allocate);
        s.write_path.memtable_arena_standard_block_allocate = snapshot_metrics(impl_->stats_.memtable_arena_standard_block_allocate);
        s.write_path.memtable_arena_large_object_allocate = snapshot_metrics(impl_->stats_.memtable_arena_large_object_allocate);
        s.write_path.memtable_flat_chunk_allocate = snapshot_metrics(impl_->stats_.memtable_flat_chunk_allocate);
        s.write_path.memtable_meta_lock_wait = snapshot_metrics(impl_->stats_.memtable_meta_lock_wait);
        s.write_path.memtable_meta_append = snapshot_metrics(impl_->stats_.memtable_meta_append);
        s.write_path.memtable_flat_record_append = snapshot_metrics(impl_->stats_.memtable_flat_record_append);
        s.write_path.memtable_flat_run_merge = snapshot_metrics(impl_->stats_.memtable_flat_run_merge);
        s.write_path.memtable_flat_snapshot_publish = snapshot_metrics(impl_->stats_.memtable_flat_snapshot_publish);
        s.write_path.memtable_flat_index_accounting = snapshot_metrics(impl_->stats_.memtable_flat_index_accounting);
        s.write_path.rotation_lock_wait = snapshot_metrics(impl_->stats_.rotation_lock_wait);
        s.write_path.rotation_write_lock_wait = snapshot_metrics(impl_->stats_.rotation_write_lock_wait);
        s.write_path.rotation_memtable_lock_wait = snapshot_metrics(impl_->stats_.rotation_memtable_lock_wait);
        s.write_path.rotation_file_number_lock_wait = snapshot_metrics(impl_->stats_.rotation_file_number_lock_wait);
        s.write_path.memtable_global_accounting = snapshot_metrics(impl_->stats_.memtable_global_accounting);
        s.write_path.memtable_flat_global_accounting = snapshot_metrics(impl_->stats_.memtable_flat_global_accounting);
        s.write_path.write_commit_accounting = snapshot_metrics(impl_->stats_.write_commit_accounting);
        s.write_path.rotation_prepare = snapshot_metrics(impl_->stats_.rotation_prepare);
        s.write_path.rotation_commit = snapshot_metrics(impl_->stats_.rotation_commit);
        s.write_path.flush_schedule_submit = snapshot_metrics(impl_->stats_.flush_schedule_submit);
        s.write_path.compaction_schedule_submit = snapshot_metrics(impl_->stats_.compaction_schedule_submit);
        s.write_path.skiplist_node_allocations = impl_->stats_.skiplist_node_allocations.load(std::memory_order_relaxed);
        s.write_path.skiplist_node_bytes = impl_->stats_.skiplist_node_bytes.load(std::memory_order_relaxed);
        s.write_path.arena_fast_allocations = impl_->stats_.arena_fast_allocations.load(std::memory_order_relaxed);
        s.write_path.arena_fallback_allocations = impl_->stats_.arena_fallback_allocations.load(std::memory_order_relaxed);
        s.write_path.arena_standard_blocks = impl_->stats_.arena_standard_blocks.load(std::memory_order_relaxed);
        s.write_path.arena_large_objects = impl_->stats_.arena_large_objects.load(std::memory_order_relaxed);
        s.write_path.arena_standard_block_bytes = impl_->stats_.arena_standard_block_bytes.load(std::memory_order_relaxed);
        s.write_path.arena_large_object_bytes = impl_->stats_.arena_large_object_bytes.load(std::memory_order_relaxed);
        s.write_path.arena_alignment_slack_bytes = impl_->stats_.arena_alignment_slack_bytes.load(std::memory_order_relaxed);
        s.write_path.flat_chunk_bytes = impl_->stats_.flat_chunk_bytes.load(std::memory_order_relaxed);
        s.write_path.skiplist_key_heap_fallbacks = impl_->stats_.skiplist_key_heap_fallbacks.load(std::memory_order_relaxed);
        s.write_path.skiplist_search_steps = impl_->stats_.skiplist_search_steps.load(std::memory_order_relaxed);
        s.write_path.skiplist_comparisons = impl_->stats_.skiplist_comparisons.load(std::memory_order_relaxed);
        s.write_path.meta_records = impl_->stats_.meta_records.load(std::memory_order_relaxed);
        s.write_path.flat_chunk_allocations = impl_->stats_.flat_chunk_allocations.load(std::memory_order_relaxed);
        s.write_path.flat_run_merge_records = impl_->stats_.flat_run_merge_records.load(std::memory_order_relaxed);
        s.write_path.completion_out_of_order_ranges = impl_->stats_.completion_out_of_order_ranges.load(std::memory_order_relaxed);
        s.write_path.completion_max_pending_ranges = impl_->stats_.completion_pending_ranges_peak.load(std::memory_order_relaxed);
        s.write_path.write_loop_attempts = impl_->stats_.write_loop_attempts.load(std::memory_order_relaxed);
        s.write_path.write_checkpoint_retries = impl_->stats_.write_checkpoint_retries.load(std::memory_order_relaxed);
        s.write_path.write_capacity_retries = impl_->stats_.write_capacity_retries.load(std::memory_order_relaxed);
        s.write_path.completion_range_search_steps = impl_->stats_.completion_range_search_steps.load(std::memory_order_relaxed);
        s.write_path.completion_range_shifted_pairs = impl_->stats_.completion_range_shifted_pairs.load(std::memory_order_relaxed);
        s.write_path.completion_ranges_absorbed = impl_->stats_.completion_ranges_absorbed.load(std::memory_order_relaxed);
        s.write_path.completion_range_reserves = impl_->stats_.completion_range_reserves.load(std::memory_order_relaxed);
        s.write_path.completion_range_reserved_pairs = impl_->stats_.completion_range_reserved_pairs.load(std::memory_order_relaxed);
        s.write_path.ryw_cache_hits = impl_->stats_.ryw_cache_hits.load(std::memory_order_relaxed);
        s.write_path.ryw_cache_misses = impl_->stats_.ryw_cache_misses.load(std::memory_order_relaxed);
        s.write_path.background_flush_ns = impl_->stats_.background_flush_ns.load(std::memory_order_relaxed);
        s.write_path.background_flushes = impl_->stats_.background_flushes.load(std::memory_order_relaxed);
        s.write_path.flush_mutex_wait_ns = impl_->stats_.flush_mutex_wait_ns.load(std::memory_order_relaxed);
        s.write_path.flush_mutex_hold_ns = impl_->stats_.flush_mutex_hold_ns.load(std::memory_order_relaxed);
        s.write_path.compaction_mutex_wait_ns = impl_->stats_.compaction_mutex_wait_ns.load(std::memory_order_relaxed);
        s.write_path.immutable_publish_ns = impl_->stats_.immutable_publish_ns.load(std::memory_order_relaxed);
        s.write_path.compaction_lock_hold_ns =
            impl_->stats_.compaction_lock_hold_ns.load(std::memory_order_relaxed);
        s.write_path.write_latency = snapshot_metrics(impl_->stats_.write_latency);
        s.write_path.flush_latency = snapshot_metrics(impl_->stats_.flush_latency);
        s.write_path.flush_build_latency = snapshot_metrics(impl_->stats_.flush_build_latency);
        s.write_path.compaction_latency = snapshot_metrics(impl_->stats_.compaction_latency);
        s.write_path.flush_mutex_wait_latency = snapshot_metrics(impl_->stats_.flush_mutex_wait_latency);
        s.write_path.flush_mutex_hold_latency = snapshot_metrics(impl_->stats_.flush_mutex_hold_latency);
        s.write_path.compaction_mutex_wait_latency = snapshot_metrics(impl_->stats_.compaction_mutex_wait_latency);
        s.write_path.compaction_mutex_hold_latency = snapshot_metrics(impl_->stats_.compaction_mutex_hold_latency);
        s.write_path.wal_encode = snapshot_metrics(impl_->stats_.wal_encode);
        s.write_path.wal_metadata_commit = snapshot_metrics(impl_->stats_.wal_metadata_commit);
        s.write_path.flush_builder_open = snapshot_metrics(impl_->stats_.flush_builder_open);
        s.write_path.flush_iterate_add = snapshot_metrics(impl_->stats_.flush_iterate_add);
        s.write_path.flush_finish = snapshot_metrics(impl_->stats_.flush_finish);
        s.write_path.flush_file_sync = snapshot_metrics(impl_->stats_.flush_file_sync);
        s.write_path.flush_directory_sync = snapshot_metrics(impl_->stats_.flush_directory_sync);
        s.write_path.flush_reader_open = snapshot_metrics(impl_->stats_.flush_reader_open);
        s.write_path.flush_manifest_commit = snapshot_metrics(impl_->stats_.flush_manifest_commit);
        s.write_path.flush_publish = snapshot_metrics(impl_->stats_.flush_publish);
        s.write_path.flush_reclaim = snapshot_metrics(impl_->stats_.flush_reclaim);
        s.write_path.compaction_plan = snapshot_metrics(impl_->stats_.compaction_plan);
        s.write_path.compaction_prepare = snapshot_metrics(impl_->stats_.compaction_prepare);
        s.write_path.compaction_run = snapshot_metrics(impl_->stats_.compaction_run);
        s.write_path.compaction_input_read = snapshot_metrics(impl_->stats_.compaction_input_read);
        s.write_path.compaction_merge_pipeline = snapshot_metrics(impl_->stats_.compaction_merge_pipeline);
        s.write_path.compaction_output_open = snapshot_metrics(impl_->stats_.compaction_output_open);
        s.write_path.compaction_output_build = snapshot_metrics(impl_->stats_.compaction_output_build);
        s.write_path.compaction_output_finish = snapshot_metrics(impl_->stats_.compaction_output_finish);
        s.write_path.compaction_output_sync = snapshot_metrics(impl_->stats_.compaction_output_sync);
        s.write_path.compaction_commit = snapshot_metrics(impl_->stats_.compaction_commit);
        s.write_path.compaction_directory_sync = snapshot_metrics(impl_->stats_.compaction_directory_sync);
        s.write_path.compaction_reader_open = snapshot_metrics(impl_->stats_.compaction_reader_open);
        s.write_path.compaction_manifest_commit = snapshot_metrics(impl_->stats_.compaction_manifest_commit);
        s.write_path.compaction_reclaim = snapshot_metrics(impl_->stats_.compaction_reclaim);
        {
            // 共享锁保障 impl_->wal_ 指针读取与轮转的独占替换互斥。
            std::shared_lock write_lk(impl_->write_mu_);
            const auto wal_stats = impl_->wal_ ? impl_->wal_->GetWriteStats(quiescent_snapshot) : WAL::WriteStats{};
            s.write_path.wal_mutex_wait_ns = impl_->stats_.wal_mutex_wait_ns.load(std::memory_order_relaxed) +
                wal_stats.mutex_wait_ns;
            s.write_path.wal_queue_wait_ns = impl_->stats_.wal_queue_wait_ns.load(std::memory_order_relaxed) +
                wal_stats.queue_wait_ns;
            s.write_path.wal_ticket_wait_ns =
                impl_->stats_.wal_ticket_wait_ns.load(std::memory_order_relaxed) +
                wal_stats.ticket_wait_ns;
            s.write_path.wal_cas_completion_wait_ns =
                impl_->stats_.wal_cas_completion_wait_ns.load(std::memory_order_relaxed) +
                wal_stats.cas_completion_wait_ns;
            s.write_path.wal_group_commit_wait = snapshot_metrics(impl_->stats_.wal_group_commit_wait);
            MergeDurationSnapshot(&s.write_path.wal_group_commit_wait,
                wal_stats.group_commit_wait);
            s.write_path.wal_cas_batch_wait = snapshot_metrics(impl_->stats_.wal_cas_batch_wait);
            MergeDurationSnapshot(&s.write_path.wal_cas_batch_wait,
                wal_stats.cas_batch_wait);
            const auto merge_duration = [](DurationSnapshot total, const DurationSnapshot& active) {
                MergeDurationSnapshot(&total, active);
                return total;
            };
            s.write_path.wal_cas_node_acquire = merge_duration(snapshot_metrics(impl_->stats_.wal_cas_node_acquire), wal_stats.cas_node_acquire);
            s.write_path.wal_cas_node_recycle = merge_duration(snapshot_metrics(impl_->stats_.wal_cas_node_recycle), wal_stats.cas_node_recycle);
            s.write_path.wal_cas_enqueue_reserve = merge_duration(snapshot_metrics(impl_->stats_.wal_cas_enqueue_reserve), wal_stats.cas_enqueue_reserve);
            s.write_path.wal_cas_enqueue_link = merge_duration(snapshot_metrics(impl_->stats_.wal_cas_enqueue_link), wal_stats.cas_enqueue_link);
            s.write_path.wal_cas_queue_drain = merge_duration(snapshot_metrics(impl_->stats_.wal_cas_queue_drain), wal_stats.cas_queue_drain);
            s.write_path.wal_cas_batch_assemble = merge_duration(snapshot_metrics(impl_->stats_.wal_cas_batch_assemble), wal_stats.cas_batch_assemble);
            s.write_path.wal_io_mutex_wait = merge_duration(snapshot_metrics(impl_->stats_.wal_io_mutex_wait), wal_stats.io_mutex_wait);
            s.write_path.wal_batch_buffer_build = merge_duration(snapshot_metrics(impl_->stats_.wal_batch_buffer_build), wal_stats.batch_buffer_build);
            s.write_path.wal_prepare_write = merge_duration(snapshot_metrics(impl_->stats_.wal_prepare_write), wal_stats.prepare_write);
            s.write_path.wal_durable_boundary = merge_duration(snapshot_metrics(impl_->stats_.wal_durable_boundary), wal_stats.durable_boundary);
            s.write_path.wal_cas_hole_wait = merge_duration(snapshot_metrics(impl_->stats_.wal_cas_hole_wait), wal_stats.cas_hole_wait);
            s.write_path.wal_cas_hole_wait_timeouts = impl_->stats_.wal_cas_hole_wait_timeouts.load(std::memory_order_relaxed) + wal_stats.cas_hole_wait_timeouts;
            s.write_path.wal_cas_hole_wait_wakeups = impl_->stats_.wal_cas_hole_wait_wakeups.load(std::memory_order_relaxed) + wal_stats.cas_hole_wait_wakeups;
            s.write_path.wal_cas_pool_hits = impl_->stats_.wal_cas_pool_hits.load(std::memory_order_relaxed) + wal_stats.cas_pool_hits;
            s.write_path.wal_cas_pool_misses = impl_->stats_.wal_cas_pool_misses.load(std::memory_order_relaxed) + wal_stats.cas_pool_misses;
            s.write_path.wal_cas_queue_reserve_retries = impl_->stats_.wal_cas_queue_reserve_retries.load(std::memory_order_relaxed) + wal_stats.cas_queue_reserve_retries;
            s.write_path.wal_cas_leader_contention = impl_->stats_.wal_cas_leader_contention.load(std::memory_order_relaxed) + wal_stats.cas_leader_contention;
            s.write_path.wal_cas_batch_adaptive_skips = impl_->stats_.wal_cas_batch_adaptive_skips.load(std::memory_order_relaxed) + wal_stats.cas_batch_adaptive_skips;
            s.write_path.wal_cas_completion_spin_iterations = impl_->stats_.wal_cas_completion_spin_iterations.load(std::memory_order_relaxed) + wal_stats.cas_completion_spin_iterations;
            s.write_path.wal_cas_completion_yields = impl_->stats_.wal_cas_completion_yields.load(std::memory_order_relaxed) + wal_stats.cas_completion_yields;
            s.write_path.capacity_fast_check = snapshot_metrics(impl_->stats_.capacity_fast_check);
            s.write_path.capacity_stop_wait = snapshot_metrics(impl_->stats_.capacity_stop_wait);
            s.write_path.capacity_slowdown_wait = snapshot_metrics(impl_->stats_.capacity_slowdown_wait);
            s.write_path.capacity_compaction_backlog_wait = snapshot_metrics(impl_->stats_.capacity_compaction_backlog_wait);
            s.write_path.wal_append_io_ns = impl_->stats_.wal_append_io_ns.load(std::memory_order_relaxed) +
                wal_stats.append_io_ns;
            s.write_path.wal_flush_to_os_ns =
                impl_->stats_.wal_flush_to_os_ns.load(std::memory_order_relaxed) +
                wal_stats.flush_to_os_ns;
            s.write_path.wal_sync_ns = impl_->stats_.wal_sync_ns.load(std::memory_order_relaxed) +
                wal_stats.sync_ns;
            s.write_path.wal_append_io_calls =
                impl_->stats_.wal_append_io_calls.load(std::memory_order_relaxed) + wal_stats.append_io_calls;
            s.write_path.wal_flush_to_os_calls =
                impl_->stats_.wal_flush_to_os_calls.load(std::memory_order_relaxed) + wal_stats.flush_to_os_calls;
            s.write_path.wal_sync_calls =
                impl_->stats_.wal_sync_calls.load(std::memory_order_relaxed) + wal_stats.sync_calls;
            s.write_path.wal_encode = snapshot_metrics(impl_->stats_.wal_encode);
            MergeDurationSnapshot(&s.write_path.wal_encode, wal_stats.encoding);
            s.write_path.wal_metadata_commit = snapshot_metrics(impl_->stats_.wal_metadata_commit);
            MergeDurationSnapshot(&s.write_path.wal_metadata_commit,
                wal_stats.metadata_commit);
            s.write_path.wal_batches = impl_->stats_.wal_batches.load(std::memory_order_relaxed) +
                wal_stats.batches;
            s.write_path.wal_records = impl_->stats_.wal_records.load(std::memory_order_relaxed) +
                wal_stats.records;
            for (int i = 0; i < 9; ++i)
                s.write_path.wal_batch_hist[i] =
                    impl_->stats_.wal_batch_hist[i].load(std::memory_order_relaxed) +
                    wal_stats.batch_size_hist[i];
        }
        {
            // Worker 队列自己用一把短锁生成一致的局部计数快照；与 WAL/DB 其它字段
            // 仍非同一线性化时刻，因此整个 Stats 继续标记为 weakly_consistent。
            const auto manifest_stats = impl_->manifest_worker_.GetStats();
            s.write_path.wal_manifest_outstanding_descriptors =
                manifest_stats.outstanding_descriptors;
            s.write_path.wal_manifest_outstanding_bytes = manifest_stats.outstanding_bytes;
            s.write_path.wal_manifest_queued_descriptors = manifest_stats.queued_descriptors;
            s.write_path.wal_manifest_inflight_descriptors = manifest_stats.in_flight_descriptors;
            s.write_path.wal_manifest_peak_outstanding_descriptors =
                manifest_stats.peak_outstanding_descriptors;
            s.write_path.wal_manifest_peak_outstanding_bytes =
                manifest_stats.peak_outstanding_bytes;
            s.write_path.wal_manifest_boundary_batches =
                manifest_stats.boundary_completion_batches;
            s.write_path.wal_manifest_boundary_descriptors =
                manifest_stats.boundary_committed_descriptors;
            s.write_path.wal_manifest_batched_descriptors = manifest_stats.batched_descriptors;
            s.write_path.wal_manifest_batch_limit_descriptors =
                static_cast<uint64_t>(impl_->opt_.wal_manifest_max_batch_descriptors);
            s.write_path.wal_manifest_max_batch_descriptors =
                manifest_stats.max_descriptors_per_batch;
            s.write_path.wal_manifest_boundary_batch_failures =
                manifest_stats.boundary_batch_failures;
            s.write_path.wal_manifest_edit_attempts =
                impl_->wal_manifest_edit_attempts_.load(std::memory_order_relaxed);
            s.write_path.wal_manifest_edit_successes =
                impl_->wal_manifest_edit_successes_.load(std::memory_order_relaxed);
            s.write_path.wal_manifest_edit_failures =
                impl_->wal_manifest_edit_failures_.load(std::memory_order_relaxed);
            s.write_path.wal_manifest_noop_batches =
                impl_->wal_manifest_noop_batches_.load(std::memory_order_relaxed);
            s.write_path.wal_manifest_batch_wait_us =
                static_cast<uint64_t>(impl_->opt_.wal_manifest_batch_wait_us);
            s.write_path.wal_manifest_batch_wait_calls = manifest_stats.timed_wait_calls;
            s.write_path.wal_manifest_batch_wait_timeouts = manifest_stats.timed_wait_timeouts;
            s.write_path.wal_manifest_batch_wait_ns = manifest_stats.timed_wait_ns;
        }
        {
            std::lock_guard lk(impl_->memtable_mu_);
            s.memtable_entries = impl_->mutable_mem_ ? impl_->mutable_mem_->Size() : 0;
            s.memtable_arena_bytes = impl_->mutable_mem_ ? impl_->mutable_mem_->MemoryUsage() : 0;
            s.immutable_memtables = impl_->immutable_mems_.size();
        }
        auto cur = impl_->versions_.Current();
        // 双层循环意图: 逐层统计文件数与字节数（写放大/空间放大观测）。
        for (auto& lvl : cur->levels) {
            s.level_files.push_back(lvl.size());
            uint64_t bytes = 0;
            for (auto& f : lvl) bytes += f.file_size;
            s.level_bytes.push_back(bytes);
        }
        // 计划 C.3：待归并字节估算（纯观测，写停前瞻预警）。
        // L0：超触发线的文件都要经 L0→L1 全量重写，按平均文件字节折算；
        // Ln（1..倒二层）：超出目标容量的字节即待下沉量（几何级数容量，
        // 与 LeveledPolicy::TargetLevelSize 同口径；double 中间量防溢出）。
        {
            uint64_t pending = 0;
            if (!s.level_files.empty() && !s.level_bytes.empty()) {
                const size_t trigger = static_cast<size_t>(std::max(1, impl_->opt_.level0_trigger));
                if (s.level_files[0] > trigger) {
                    const uint64_t avg = s.level_bytes[0] / s.level_files[0];
                    pending += (s.level_files[0] - trigger) * avg;
                }
            }
            for (size_t lv = 1; lv + 1 < s.level_bytes.size(); ++lv) {
                double target = static_cast<double>(impl_->opt_.max_bytes_for_level_base);
                for (size_t i = 1; i < lv; ++i) target *= impl_->opt_.max_bytes_for_level_multiplier;
                const uint64_t t = static_cast<uint64_t>(target);
                if (s.level_bytes[lv] > t) pending += s.level_bytes[lv] - t;
            }
            s.pending_compaction_bytes = pending;
        }
        s.user_write_bytes = impl_->stats_.user_write_bytes.load(std::memory_order_relaxed);
        s.flush_bytes = impl_->stats_.flush_bytes.load(std::memory_order_relaxed);
        s.compaction_input_bytes = impl_->stats_.compaction_input_bytes.load(std::memory_order_relaxed);
        s.compaction_output_bytes = impl_->stats_.compaction_output_bytes.load(std::memory_order_relaxed);
        // DownForce 决策观测 + 写放大分层分解（纯观测）。
        if (impl_->policy_) {
            s.compaction_conflict_candidates = impl_->policy_->ConflictCandidates();
            s.compaction_conflict_blocked = impl_->policy_->ConflictBlocked();
        }
        s.compaction_output_by_level.resize(AtomicStats::kLevelStatSlots);
        s.compaction_tasks_by_level.resize(AtomicStats::kLevelStatSlots);
        for (size_t i = 0; i < AtomicStats::kLevelStatSlots; ++i) {
            s.compaction_output_by_level[i] =
                impl_->stats_.compaction_output_by_level[i].load(std::memory_order_relaxed);
            s.compaction_tasks_by_level[i] =
                impl_->stats_.compaction_tasks_by_level[i].load(std::memory_order_relaxed);
        }
        s.block_reads = EngineCounters::block_reads.load(std::memory_order_relaxed);
        s.block_read_bytes = EngineCounters::block_read_bytes.load(std::memory_order_relaxed);
        s.block_cache_lookups = EngineCounters::block_cache_lookups.load(std::memory_order_relaxed);
        s.block_cache_hits = EngineCounters::block_cache_hits.load(std::memory_order_relaxed);
        s.block_cache_misses = EngineCounters::block_cache_misses.load(std::memory_order_relaxed);
        s.prefetch_blocks = EngineCounters::prefetch_blocks.load(std::memory_order_relaxed);
        s.prefetch_bytes = EngineCounters::prefetch_bytes.load(std::memory_order_relaxed);
        s.iterator_direct_read_calls = EngineCounters::iterator_direct_read_calls.load(std::memory_order_relaxed);
        s.iterator_direct_read_bytes = EngineCounters::iterator_direct_read_bytes.load(std::memory_order_relaxed);
        s.io_overlap_events = impl_->stats_.overlap_events.load(std::memory_order_relaxed);
        s.recovery_metrics_available = impl_->stats_.recovery_metrics_available;
        s.recovery_total_ns = impl_->stats_.recovery_total_ns;
        s.recovery_manifest_ns = impl_->stats_.recovery_manifest_ns;
        s.recovery_wal_scan_ns = impl_->stats_.recovery_wal_scan_ns;
        s.recovery_wal_replay_ns = impl_->stats_.recovery_wal_replay_ns;
        s.recovery_wal_files = impl_->stats_.recovery_wal_files;
        s.recovery_wal_bytes = impl_->stats_.recovery_wal_bytes;
        s.recovery_wal_records_scanned = impl_->stats_.recovery_wal_records_scanned;
        s.recovery_wal_records_applied = impl_->stats_.recovery_wal_records_applied;
        s.recovery_sst_files = impl_->stats_.recovery_sst_files;
        s.recovery_sst_bytes = impl_->stats_.recovery_sst_bytes;
        // B.3: 活跃快照数（无锁原子计数）；长期不降 = 快照泄漏信号。
        s.active_snapshots = impl_->snapshots_->Count();
        s.tuned_bloom_bits = TunedBloomBits();
        s.memtable_type = lsm::MemTableTypeName(impl_->opt_.memtable_type);
        s.filter_kind = FilterKindName();
        s.compaction_io = CompactionIOName();
        if (impl_->filter_telemetry_) {
            s.filter_lookups = impl_->filter_telemetry_->lookups.load(std::memory_order_relaxed);
            s.filter_rejects = impl_->filter_telemetry_->bloom_rejects.load(std::memory_order_relaxed);
            s.filter_false_positives = impl_->filter_telemetry_->false_positives.load(std::memory_order_relaxed);
            s.filter_hits = impl_->filter_telemetry_->bloom_hits.load(std::memory_order_relaxed);
        }
        if (impl_->scheduler_) {
            s.scheduler_flush_tasks = impl_->scheduler_->FlushCompleted();
            s.scheduler_compaction_tasks = impl_->scheduler_->CompactionCompleted();
            // queued 是尚未开始的等待任务；backlog = queued + running。
            // 历史 *_queue_depth 保留为 backlog 兼容别名。
            s.flush_queued_tasks = impl_->scheduler_->FlushQueued();
            s.compaction_queued_tasks = impl_->scheduler_->CompactionQueued();
            s.flush_tasks_inflight = static_cast<size_t>(impl_->scheduler_->FlushRunning());
            s.compaction_tasks_inflight = static_cast<size_t>(impl_->scheduler_->CompactionRunning());
            s.flush_backlog_depth = s.flush_queued_tasks + s.flush_tasks_inflight;
            s.compaction_backlog_depth = s.compaction_queued_tasks + s.compaction_tasks_inflight;
            s.flush_queue_depth = s.flush_backlog_depth;
            s.compaction_queue_depth = s.compaction_backlog_depth;
            s.flush_tasks_submitted = impl_->scheduler_->FlushSubmitted();
            s.compaction_tasks_submitted = impl_->scheduler_->CompactionSubmitted();
            s.flush_tasks_started = impl_->scheduler_->FlushStarted();
            s.compaction_tasks_started = impl_->scheduler_->CompactionStarted();
            s.flush_queue_wait_ns = impl_->scheduler_->FlushQueueWaitNs();
            s.compaction_queue_wait_ns = impl_->scheduler_->CompactionQueueWaitNs();
            s.flush_task_run_ns = impl_->scheduler_->FlushRunNs();
            s.compaction_task_run_ns = impl_->scheduler_->CompactionRunNs();
            s.flush_queue_oldest_age_ns = impl_->scheduler_->FlushOldestQueueAgeNs();
            s.compaction_queue_oldest_age_ns = impl_->scheduler_->CompactionOldestQueueAgeNs();
            s.flush_inflight_oldest_age_ns = impl_->scheduler_->FlushOldestInflightAgeNs();
            s.compaction_inflight_oldest_age_ns = impl_->scheduler_->CompactionOldestInflightAgeNs();
        }
        return s;
    }

} // namespace lsm
