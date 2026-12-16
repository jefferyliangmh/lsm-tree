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
                return false;  // Reject aliases such as WAL-01.log.
            uint32_t segment = 0;
            if (parsed.ptr != end) {
                if (*parsed.ptr != '_') return false;
                const char* segment_begin = parsed.ptr + 1;
                const auto segment_parsed = std::from_chars(segment_begin, end, segment);
                if (segment_parsed.ec != std::errc{} || segment_parsed.ptr != end ||
                    segment == 0 ||
                    std::to_string(segment) != std::string(segment_begin, end))
                    return false;  // Reject aliases such as WAL-1_01.log.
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
            tuning.cas_leader = opt.wal_cas;
            tuning.cas_batch_us = opt.wal_cas_batch_us;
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
            TimedFlushLock(std::mutex& m, std::atomic<uint64_t>& c, bool collect_stats)
                : lk(m, std::defer_lock) {
                const auto started = collect_stats ? std::chrono::steady_clock::now()
                    : std::chrono::steady_clock::time_point{};
                lk.lock();
                if (collect_stats)
                    c.fetch_add(ElapsedNanos(started), std::memory_order_relaxed);
            }
        };

        // C2 计时守卫 TimedCompactionLock 已迁移至 db.h 私有区
        //（CompactLocked 签名需要；单一所有权放/回锁修复见其注释）。

        // 同进程内已打开的目录登记表。文件锁只能挡住"另一个进程"，
        // POSIX fcntl 对同进程的第二个 fd 直接放行，会让两个 DB 实例
        // 同时重放 WAL、同时追加 MANIFEST。这里补齐这一层。
        std::mutex g_open_dirs_mu;
        std::map<std::string, int> g_open_dirs;
        // One-shot fault hook for the narrow interval after a sequence-completion
        // reservation is consumed but before the contiguous watermark is published.
        std::atomic<bool> g_fail_next_completion_after_slot_release{ false };
        // One-shot deterministic fault for read-path exception handling tests.
        std::atomic<bool> g_fail_next_point_read_for_testing{ false };
        // WR-D1 test hook: pause the next CompleteSequenceRange at entry (WAL
        // already durable, MemTable applied, WAL internal locks released) until
        // the test releases it. This deterministically lags the contiguous
        // watermark behind a later batch that completes on another thread.
        // The paused writer still holds write_mu_ shared, so tests must not
        // request exclusive-write operations (Flush/rotation) while paused.
        std::atomic<bool> g_pause_next_completion{ false };
        std::atomic<bool> g_completion_pause_entered{ false };
        std::atomic<bool> g_completion_pause_release{ false };
        std::mutex g_completion_pause_mu;
        std::condition_variable g_completion_pause_cv;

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
                // Release the OS lock before removing the process-local reservation.
                // Otherwise another same-process opener could pass the registry while
                // the previous constructor still owns the inter-process lock.
                if (handle && *handle) {
                    void* owned = *handle;
                    *handle = nullptr;
                    try { FileSystem::Default()->UnlockFile(owned); }
                    catch (...) {
                        std::fprintf(stderr, "[DB ctor] UnlockFile raised during rollback\\n");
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
                        std::fprintf(stderr, "[DB ctor] open-directory rollback failed\\n");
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
        // Number of WAL-reserved writes that may still need one out-of-order
        // completion interval. Capacity is reserved before WAL sequence allocation,
        // so CompleteSequenceRange never allocates after data has been published.
        size_t completion_slots_inflight_ = 0;
        // WR-D1 (read-your-own-writes, default-on): per-thread upper bound of
        // the last write this DB acknowledged on that thread. Implicit reads
        // and new snapshots wait until the contiguous completed watermark has
        // caught up with the calling thread's own acknowledged sequence, so a
        // successful Put/Write is immediately visible to the same thread even
        // when concurrent batches complete out of order and the watermark lags.
        // Cross-thread visibility keeps the contiguous-watermark semantics.
        // Entries are created before WAL sequence allocation (retryable failure
        // zone); updates after completion are allocation-free find+assign.
        // Thread-id reuse is harmless: the watermark is monotonic, so a stale
        // bound left by an exited thread is either already satisfied or the DB
        // is frozen (the wait predicate exits fail-closed).
        std::mutex ryw_mu_;
        std::unordered_map<std::thread::id, uint64_t> ryw_seq_;
        // Notified by CompleteSequenceRange whenever the watermark advances.
        // Waiters hold watermark_mu_ and use this cv; the predicate also exits
        // on the sticky freeze flags and shutdown so no read can hang forever.
        std::condition_variable ryw_cv_;
        // A WAL-backed write failed in a way that may leave the active generation
        // uncertain (partial MemTable apply or an escaped Append exception). Keep
        // the active WAL as the recovery source and forbid rotation/flush until reopen.
        std::atomic<bool> memtable_apply_failed_{ false };
        // A durable metadata change may outlive a failed read-view publication.
        // Preserve the prior SuperVersion and reject mutations until reopen.
        std::atomic<bool> superversion_publish_failed_{ false };
        // WR-D6: sticky background maintenance failure. Set when a background
        // flush/compaction worker fails on SST I/O (or throws) and when a
        // foreground flush fails after the data was already durable. The WAL
        // still holds every acknowledged write, so the failure is recoverable
        // by reopening; until then the instance refuses new writes instead of
        // growing memory/WAL behind maintenance that cannot persist data.
        // Cleared only by a successful full flush drain (foreground recovery
        // after a transient fault) or implicitly by reopening the database.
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
        // Snapshot registration excludes compaction for the entire compaction
        // transaction, including periods where compaction_mu_ is temporarily released
        // for parallel Run workers. This prevents a new snapshot from appearing after
        // the active-snapshot list was captured but before a CompactionFilter drops data.
        mutable std::shared_mutex snapshot_compaction_mu_;
        mutable std::shared_mutex write_mu_;
        // Checkpoint gate: writers take the atomic fast path after acquiring
        // write_mu_; checkpoint activation first drains that shared-lock cohort.
        std::atomic<bool> checkpoint_active_{ false };
        std::mutex checkpoint_serial_mu_;
        std::mutex checkpoint_gate_mu_;
        std::condition_variable checkpoint_gate_cv_;
        std::mutex rotate_mu_;
        std::mutex flush_mu_;
        std::mutex file_number_mu_;
        // Serializes WAL MANIFEST metadata callbacks with flush replay-floor edits.
        // Lock order when combined with memtable_mu_ is memtable_mu_ -> wal_metadata_mu_.
        std::mutex wal_metadata_mu_;
        std::condition_variable memtable_cv_;
        std::shared_ptr<ShardedLRUCache> block_cache_;
        VersionSet versions_;
        // VersionSet must outlive WAL: WAL::~WAL may commit a final durable boundary
        // through MetadataCallbacks while stopping its background Sync thread.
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
                    if (durable_size < old_size && last_sequence <= old_sequence)
                        return Status::OK(); // an older Sync callback arrived after a newer one
                    if (durable_size == old_size && last_sequence == old_sequence)
                        return Status::OK(); // duplicate Sync of the same stable prefix
                    if (durable_size <= old_size || last_sequence <= old_sequence)
                        return Status::Corruption(
                            "WAL durable size/sequence boundary did not advance together");
                }
                VersionEdit edit;
                edit.AddWalDurableBoundary(generation, segment, durable_size, last_sequence);
                return versions_.LogAndApply(&edit, {});
            }
            catch (const std::exception& e) {
                return Status::IOError(std::string("WAL durable-boundary commit failed: ") + e.what());
            }
            catch (...) {
                return Status::IOError("WAL durable-boundary commit failed");
            }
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
            Status st = FileSystem::Default()->NewAppendableFile(path, &initial_file);
            if (!st.ok()) return st;
            if (initial_file->Size() != 0)
                return Status::Corruption("new WAL generation path already contains data");
            st = initial_file->Sync();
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
              versions_(opt_.db_path, opt_, block_cache_) {}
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

        // Install rollback before reserving the in-process key or opening LOCK.
        // POSIX fcntl locks are process-associated: opening a second fd and then
        // unlocking it can release the first DB instance's lock in this process.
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
            // Reserve locally before LockFile: a same-process second open must be
            // rejected before it can open/close another fd for the same fcntl lock.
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
        // 开关分派: pipelined_compaction_io=true（默认）时读下一块与写上一块
        // 流水线重叠；false 走同步 I/O，作 A/B 对照与回退路径。
        if (impl_->opt_.pipelined_compaction_io)
            impl_->compaction_io_ = std::make_unique<PipelinedCompactionIO>();
        else
            impl_->compaction_io_ = std::make_unique<SyncCompactionIO>();
        // C.2: 后台写限速（0=不限速，默认既有行为）。
        impl_->rate_limiter_.SetRate(impl_->opt_.background_write_rate);
        impl_->compaction_io_->SetRateLimiter(&impl_->rate_limiter_);
        // D.1: 无回调且设了 log_path 时构造文件 logger（打开失败内部回退 stderr）。
        if (!impl_->opt_.logger && !impl_->opt_.log_path.empty())
            impl_->file_logger_ = std::make_unique<FileLogger>(impl_->opt_.log_path);

        // 关键: 恢复第一步——回放 MANIFEST（VersionEdit 日志）重建 VersionSet：
        // 各层 SST 清单、last_sequence、log_number。此时尚无 WAL 重放。
        auto st = impl_->versions_.Recover(impl_->read_only_);
        if (!st.ok()) throw std::runtime_error("VersionSet recover: " + st.ToString());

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
                // A malformed file using the reserved WAL namespace must not be
                // silently ignored: it may contain the only copy of acknowledged data.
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

        // If MANIFEST tracking is enabled, it is authoritative for every new-format
        // generation still in the replay range. Directory enumeration may find
        // empty prebuild orphans, but it must never reconstruct a missing high-water
        // mark or silently accept a missing published segment.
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

            // A segment above the MANIFEST high-water mark or a newer generation
            // absent from MANIFEST may be an empty prebuild/aborted-create orphan.
            // A nonempty such file could contain data that was never committed to
            // the authoritative WAL set, so refuse to guess.
            wal_generations.erase(std::remove_if(wal_generations.begin(),
                wal_generations.end(), [&](const WalRef& entry) {
                    const auto tracked = tracked_wal_generations.find(entry.generation);
                    bool uncommitted = false;
                    if (tracked != tracked_wal_generations.end()) {
                        if (tracked->second.obsolete) return false;
                        uncommitted = entry.segment > tracked->second.highest_segment;
                    }
                    else {
                        // A generation above the legacy cutoff is suspicious only
                        // while it remains in the replay range. After the durable
                        // replay floor advances, snapshot compaction may omit its
                        // obsolete event while delayed file reclamation leaves the
                        // old WAL files on disk.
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

        // Segment indices are allocated consecutively within a WAL generation.
        // A missing middle segment must not be silently skipped: later segments
        // can still have increasing sequence numbers, so sequence validation
        // alone cannot reveal the lost records. Older generations below the
        // MANIFEST replay floor are already obsolete and need not be checked.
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
        // A zero replay floor means the legacy wal.log is still the oldest
        // required generation. The presence of a newer numbered generation does
        // not replace it: the legacy file may contain acknowledged records from
        // the immutable table that was rotated before the first flush committed.
        // Replaying only later WALs would accept a sequence gap and silently lose
        // those earlier records.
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
        // A brand-new empty database has no WAL records to replay. Do not
        // invent a wal.log input before it exists: the active WAL is created
        // below, after recovery. Missing WALs referenced by a non-empty
        // MANIFEST were rejected above and are never treated as synthetic.
        // Probe logical WAL sizes once. Precreated future segments are legitimate
        // zero-length files; only a nonempty later file proves that an earlier
        // segment was sealed and followed by acknowledged data. If such a later
        // file exists, a torn tail in the current file is not a recoverable
        // end-of-log condition and must be treated as corruption.
        std::vector<size_t> later_nonempty_wal_count(wal_inputs.size() + 1, 0);
        for (size_t i = 0; i < wal_inputs.size(); ++i) {
            std::unique_ptr<RandomAccessFile> probe;
            const Status probe_status =
                FileSystem::Default()->NewRandomAccessFile(wal_inputs[i].path, &probe);
            if (probe_status.IsNotFound()) continue; // Synthetic empty wal.log on a new DB.
            if (!probe_status.ok())
                throw std::runtime_error("probe WAL size " + wal_inputs[i].path +
                    ": " + probe_status.ToString());
            if (probe->Size() != 0) later_nonempty_wal_count[i] = 1;
        }
        for (size_t i = wal_inputs.size(); i > 0; --i)
            later_nonempty_wal_count[i - 1] += later_nonempty_wal_count[i];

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
                // A torn tail is tolerable only at the end of the nonempty WAL
                // stream. An earlier segment was sealed before later data could
                // be appended; truncating it and replaying a later segment would
                // silently skip acknowledged records.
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
        // For MANIFEST-tracked WALs, point-in-time recovery may truncate only an
        // unconfirmed tail when every later published segment is empty. Nonempty
        // later segments would need a transactional high-water rollback, so fail
        // closed rather than deleting files that MANIFEST still declares.
        if (pit_stopped && wal_tracking_enabled &&
            later_nonempty_wal_count[pit_replayed_count] != 0)
            throw std::runtime_error(
                "point-in-time recovery stopped before later nonempty MANIFEST-tracked WAL data");

        // kPointInTime 停点善后：legacy WAL 可删除更晚代际；tracked WAL 保留
        // MANIFEST 已发布的空后缀，避免未经事务提交就降低高水位。
        // 保证下次打开不会重放一致点之后的不可信数据。删除失败则拒绝打开
        //（宁可报错，不能留下"半恢复"状态）。此为该模式的显式语义，非默认行为。
        if (pit_stopped && !wal_tracking_enabled) {
            // Legacy WAL has no MANIFEST high-water to preserve. Keep the historic
            // point-in-time behavior: delete the untrusted suffix for writable opens
            // and hide it from this read-only instance.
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
            // Legacy WALs are replayed above and retained. A fresh tracked
            // generation is committed only after its empty segment 0 and directory
            // entry are durable; future segment/Sync metadata uses the callbacks.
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
                impl_->opt_.flush_threads, impl_->opt_.compaction_threads);
            // Any failure here unwinds through CtorLockGuard, which releases both
            // the OS lock and the process-local reservation in the correct order.
            impl_->bg_ = std::jthread([this] { BackgroundLoop(); });
        }
        // 构造成功：解除栈上守卫，锁所有权交还 impl_->lock_handle_ 成员，由 ~DB 释放。
        // 此后不再有任何抛异常路径，守卫即便保留也无副作用，dismiss 仅为语义清晰。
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
        // Keep the process-local reservation until teardown and the OS unlock
        // have both completed. Releasing it at destructor entry permits a second
        // same-process DB to race the still-running flush/compaction shutdown.
        impl_->shutdown_.store(true, std::memory_order_release);
        impl_->background_cv_.notify_all();
        impl_->memtable_cv_.notify_all();
        // WR-D1: implicit readers waiting for their own writes must observe
        // shutdown and exit fail-closed instead of hanging in teardown.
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
                // Unlock first; the process-local reservation prevents another
                // same-process open from entering during the fcntl unlock window.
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

            // A partially applied WAL batch must remain in the active WAL; final
            // Flush/Compaction would otherwise persist only its memtable prefix
            // and may delete the complete recovery record.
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
            // WR-D6: background maintenance already failed on this instance;
            // a final flush would very likely fail the same way and add noise.
            // Every acknowledged write is still in the WAL; reopen recovers.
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
            TimedCompactionLock lk(impl_->compaction_mu_, impl_->stats_.compaction_lock_hold_ns,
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
            // Candidate construction and RCU retirement reservation happen
            // before exchange. A throw therefore leaves the previous view intact.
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
        // Keep ownership until Install has completed. Building the view or
        // reserving the RCU retirement slot may throw; neither failure may leak
        // the candidate SuperVersion.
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
            // Count each meta source by its actual payload type. Treating every
            // meta-only SST as both types forced Merge-only databases to scan all
            // meta blocks for range tombstones on every point lookup (and vice versa).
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
            WriteBatch batch;
            batch.Put(key, value);
            return WriteInternal(batch.entries, wo.sync);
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
            WriteBatch batch;
            batch.Delete(key);
            return WriteInternal(batch.entries, wo.sync);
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
            WriteBatch batch;
            batch.entries.push_back({ RecordType::kRangeDeletion, begin_key, end_key });
            return WriteInternal(batch.entries, wo.sync);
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
            WriteBatch batch;
            batch.entries.push_back({ RecordType::kMerge, key, value });
            return WriteInternal(batch.entries, wo.sync);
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
    Status DB::WriteInternal(const std::vector<WriteBatch::Entry>& entries, bool sync) {
        // Track the only interval for which WAL may have committed while the
        // matching MemTable application/completion publication has not finished.
        // An unexpected exception in that window must freeze the DB and leave the
        // contiguous read watermark before the batch.
        uint64_t wal_range_pending_apply = 0;
        bool batch_completed = false;
        // B.6: 只读实例拒绝一切写入（Put/Delete/Write 全重载在此统一拦截），
        // 放在空批短路之前——只读语义优先于"空批 OK"的常规捷径。
        if (impl_->read_only_) return Status::IOError("database is read-only");
        if (impl_->memtable_apply_failed_.load(std::memory_order_acquire) ||
            impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status(Code::kIOError);
        // WR-D6: sticky background maintenance failure refuses new writes;
        // acknowledged data stays in the WAL and a reopen recovers the instance.
        if (impl_->bg_error_.load(std::memory_order_acquire))
            return Status::IOError("background maintenance failed; reopen for recovery");
        if (entries.empty()) return Status::OK();
        // single: 单条快路径开关——走 WAL::Append 免批编码开销。
        const bool single = entries.size() == 1;
        const WriteBatch::Entry* first = &entries[0];

        // 背压重试循环: 每轮先等容量再抢共享锁复核；终止于写入成功或出错。
        try {
        while (true) {
            const auto capacity_started = impl_->opt_.collect_write_path_stats
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            Status capacity_status = WaitForWriteCapacity();
            if (impl_->opt_.collect_write_path_stats)
                impl_->stats_.capacity_wait_ns.fetch_add(ElapsedNanos(capacity_started),
                    std::memory_order_relaxed);
            if (!capacity_status.ok()) return capacity_status;

            const auto write_lock_started = impl_->opt_.collect_write_path_stats
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            // 关键: 写者只取共享端；此锁覆盖 WAL 追加 + memtable 插入 + 轮转判断，
            // 直到函数返回（或轮转前主动 unlock）。轮转指针替换取独占端时，
            // 所有在途写者都已完成，保证 Add 与 shared_ptr 赋值不竞争。
            std::shared_lock write_lk(impl_->write_mu_);
            // The exclusive write_mu_ acquisition used by CreateCheckpoint
            // drains all earlier writers before publishing checkpoint_active_.
            // A writer that arrives afterwards drops its shared lock before
            // waiting, so it cannot block checkpoint Flush/rotation.
            if (impl_->checkpoint_active_.load(std::memory_order_acquire)) {
                write_lk.unlock();
                std::unique_lock gate_lock(impl_->checkpoint_gate_mu_);
                impl_->checkpoint_gate_cv_.wait(gate_lock, [&] {
                    return !impl_->checkpoint_active_.load(std::memory_order_acquire);
                });
                continue;
            }
            if (impl_->opt_.collect_write_path_stats)
                impl_->stats_.write_lock_wait_ns.fetch_add(ElapsedNanos(write_lock_started),
                    std::memory_order_relaxed);
            if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
                return Status::IOError("WAL/MemTable write path failed; reopen for recovery");
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            // WR-D6: re-check under the write lock; a background worker may
            // have frozen maintenance between capacity wait and admission.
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
                std::lock_guard lk(impl_->memtable_mu_);
                capacity_available = impl_->immutable_mems_.size() < impl_->opt_.immutable_stop_threshold;
            }
            if (!capacity_available) {
                // 容量又满: 放掉共享锁回到循环开头重新走背压等待，
                // 避免持锁睡眠挡住轮转的独占端。
                write_lk.unlock();
                continue;
            }

            // s: 本批在 WAL 组提交中分到的首个序列号（批内连续递增）。
            uint64_t s = 0;
            const auto wal_started = impl_->opt_.collect_write_path_stats
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            // 开关分派: 单条走 Append，多条走 AppendBatch（P1-8，整批一次
            // leader/follower 组提交）。返回即代表本批已按有效口径落盘：
            // 非预算——全局 sync_wal 或本批显式 sync 任一为真即 fsync；
            // 预算——显式 sync 批返回前 fsync，其余进入内核即返回（B.2）。
            // 注: Pipelined Write（WAL入队→memtable insert→等WAL I/O）经测试验证
            // 在 sync=false 场景收益为负——WAL I/O 已足够快（连续 leader 优化已
            // 消除主要等待），两阶段调用增加的锁开销 > memtable insert 与 I/O
            // 重叠收益。因此该接口已完全删除，写路径统一走同步组提交。
            // Reserve one completion-interval slot before WAL can allocate a
            // sequence range. Concurrent writers account for both already queued
            // intervals and all reservations that may later complete out of order.
            try {
                std::lock_guard watermark_lk(impl_->watermark_mu_);
                const size_t max_size = impl_->completed_ranges_.max_size();
                if (impl_->completion_slots_inflight_ >= max_size ||
                    impl_->completed_ranges_.size() >
                        max_size - impl_->completion_slots_inflight_ - 1)
                    throw std::length_error("too many in-flight sequence completions");
                const size_t required = impl_->completed_ranges_.size() +
                    impl_->completion_slots_inflight_ + 1;
                if (impl_->completed_ranges_.capacity() < required)
                    impl_->completed_ranges_.reserve(required);
                // WR-D1: register this thread's read-your-writes slot before
                // any WAL sequence exists. A map allocation failure here is a
                // retryable pre-sequence error handled by the catch below;
                // the post-completion update is then an allocation-free
                // find+assign and cannot fail after the write is durable.
                {
                    std::lock_guard ryw_lk(impl_->ryw_mu_);
                    impl_->ryw_seq_.try_emplace(std::this_thread::get_id(), 0);
                }
                ++impl_->completion_slots_inflight_;
            }
            catch (...) {
                // No WAL call has happened and no completion reservation was
                // published. Capacity exhaustion or bad_alloc is a retryable
                // pre-sequence failure, not a reason to poison the DB.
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
                st = single
                    ? impl_->wal_->Append(first->key, first->value, first->type, &s, sync)
                    : impl_->wal_->AppendBatch(entries, &s, sync);
            }
            catch (...) {
                // WAL reports its assigned sequence through s immediately after
                // reservation. If s is still zero, the exception happened before
                // sequence allocation and no WAL tail/state can be uncertain.
                if (s == 0) {
                    completion_slot.Cancel();
                    return Status(Code::kIOError);
                }

                // Once a sequence was reserved, an escaped exception may have
                // interrupted encoding/append after the WAL state changed. Do not
                // apply the batch to MemTable; mark its range consumed for the
                // watermark, preserve the active WAL, and require reopen.
                impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                wal_range_pending_apply = s;
                // CompleteSequenceRange owns the reserved-slot decrement once
                // entered. Disarm the guard first so an exception after that
                // decrement cannot make its destructor subtract the slot twice.
                completion_slot.Release();
                CompleteSequenceRange(s, s + entries.size() - 1);
                wal_range_pending_apply = 0;
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                return Status(Code::kIOError);
            }
            if (impl_->opt_.collect_write_path_stats)
                impl_->stats_.wal_append_ns.fetch_add(ElapsedNanos(wal_started),
                    std::memory_order_relaxed);
            if (!st.ok()) {
                // 错误分支: WAL 已分配号段但写盘失败——数据不会进 memtable，
                // 但号段必须记为已消耗，防止后续写入复用造成序列号冲突。
                if (s != 0) {
                    // A failed WAL append still consumes its assigned sequence
                    // range. Freeze the DB exactly like the escaped-exception
                    // path above (WAL-D1): the WAL may carry a sequence hole or
                    // a torn tail, so later writes must not be acknowledged on
                    // this generation; recovery after reopen decides the truth.
                    // If publishing that gap itself throws, the outer boundary
                    // freezes the DB rather than reusing the sequence.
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
            // From this point WAL acknowledged a complete batch. Until MemTable
            // apply and completed watermark publication both finish, an exception
            // must make this generation recovery-only.
            wal_range_pending_apply = s;

            bool need_flush = false;
            size_t user_bytes = 0;
            // 循环意图: 累计本批用户字节数（key+value，不含内部编码开销），供统计。
            for (const auto& e : entries) user_bytes += e.key.size() + e.value.size();

            // SkipList 分片自带锁，可并发 Add；AppendOnly 表必须整体串行。
            const auto add_started = impl_->opt_.collect_write_path_stats
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            // Merge operands are retained for the lifetime of this memtable.
            // Snapshot count is insufficient for reclamation: implicit Get and
            // MultiGet readers pin a SuperVersion and completed_seq without
            // registering in SnapshotRegistry.

            if (impl_->mutable_mem_->IsThreadSafeAdd()) {
                // 快路径（SkipList 分片表）: 不抢 impl_->memtable_mu_，分片内部锁
                // 已保证并发安全，实测 memtable_lock 等待恒 0。
                uint64_t seq = s;
                // 任一异常意味着 WAL 已包含完整批次、MemTable 可能只有前缀；
                // 冻结当前代际，禁止 Flush/轮转清理 WAL，交由重开重放。
                try {
                    for (const auto& e : entries) {
                        detail::ApplyWrite(impl_->mutable_mem_.get(), e.type,
                            e.key, e.value, seq);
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
                if (impl_->opt_.collect_write_path_stats)
                    impl_->stats_.memtable_add_ns.fetch_add(ElapsedNanos(add_started),
                        std::memory_order_relaxed);
                // C0.1: 批内插入全部完成 → 登记区间 [s, last]：推进 impl_->seq_
                //（只前进不后退，release 与读侧 acquire 配对 5.5）并把连续
                // 完成前缀吸收进快照水位（乱序批由挂起集合补发）。
                // Transfer the reservation to CompleteSequenceRange before
                // entering it; the guard must not decrement a slot that the
                // completion path may already have consumed if it throws.
                completion_slot.Release();
                CompleteSequenceRange(s, s + entries.size() - 1);
                wal_range_pending_apply = 0;
                batch_completed = true;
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
                const auto lock_started = impl_->opt_.collect_write_path_stats
                    ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
                std::lock_guard lk(impl_->memtable_mu_);
                if (impl_->opt_.collect_write_path_stats)
                    impl_->stats_.memtable_lock_wait_ns.fetch_add(ElapsedNanos(lock_started),
                        std::memory_order_relaxed);
                uint64_t seq = s;
                // WAL contains the complete batch but MemTable may contain only
                // its prefix. Freeze this generation and preserve WAL for replay.
                try {
                    for (const auto& e : entries) {
                        detail::ApplyWrite(impl_->mutable_mem_.get(), e.type,
                            e.key, e.value, seq);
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
                if (impl_->opt_.collect_write_path_stats)
                    impl_->stats_.memtable_add_ns.fetch_add(ElapsedNanos(add_started),
                        std::memory_order_relaxed);
                // C0.1: 与快路径一致——整段插入在锁内完成后登记区间。
                // 进入 CompleteSequenceRange 后由它消费 slot；提前转移所有权，
                // 避免水位发布异常发生在 slot 扣减之后时 RAII 再次扣减。
                completion_slot.Release();
                CompleteSequenceRange(s, s + entries.size() - 1);
                wal_range_pending_apply = 0;
                batch_completed = true;
                // C5: 与快路径同一口径（含 WAL 字节上限）。
                need_flush = impl_->mutable_mem_->Size() >= impl_->opt_.memtable_entries ||
                    impl_->mutable_mem_->Bytes() >= impl_->opt_.memtable_bytes ||
                    (impl_->opt_.max_wal_bytes > 0 && impl_->wal_ &&
                        impl_->wal_->BytesWritten() >= impl_->opt_.max_wal_bytes);
            }
            // WR-D1: publish this thread's acknowledged sequence bound. The
            // entry was created in the pre-WAL reservation zone, so this is an
            // allocation-free find+assign that cannot throw bad_alloc. Only
            // successful writes (batch_completed) reach this point; failed
            // writes never raise the bound. The catch-all below may still
            // return OK for this write, and the bound is already recorded.
            {
                std::lock_guard ryw_lk(impl_->ryw_mu_);
                auto ryw_it = impl_->ryw_seq_.find(std::this_thread::get_id());
                if (ryw_it != impl_->ryw_seq_.end()) {
                    const uint64_t last = s + entries.size() - 1;
                    if (last > ryw_it->second) ryw_it->second = last;
                }
            }
            impl_->stats_.user_write_bytes.fetch_add(user_bytes, std::memory_order_relaxed);
            impl_->stats_.puts.fetch_add(entries.size(), std::memory_order_relaxed);

            if (need_flush) {
                // 关键: 先放掉共享锁再轮转——RotateMemtable 的指针替换段要
                // 取独占端，持共享锁去等独占会自死锁。本批数据已插入旧表，
                // 放锁不影响其可见性。
                write_lk.unlock();
                const auto rotation_started = impl_->opt_.collect_write_path_stats
                    ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
                Status rotate_status;
                try {
                    rotate_status = RotateMemtable();
                }
                catch (...) {
                    // This write is already durable in WAL and applied to MemTable.
                    // Rotation is maintenance; resource exhaustion must not turn
                    // an acknowledged write into an escaping exception.
                    rotate_status = Status(Code::kIOError);
                }
                if (impl_->opt_.collect_write_path_stats)
                    impl_->stats_.rotation_ns.fetch_add(ElapsedNanos(rotation_started),
                        std::memory_order_relaxed);
                if (!rotate_status.ok())
                    std::fprintf(stderr,
                        "[lsm] automatic memtable rotation deferred; background retry required\n");
                try {
                    ScheduleFlush();
                }
                catch (...) {
                    // BackgroundLoop also polls the immutable queue. A scheduling
                    // allocation failure must not change the result of the write.
                    std::fprintf(stderr, "[lsm] flush scheduling deferred after write\n");
                }
            }
            return Status::OK();
        }
        }
        catch (...) {
            if (wal_range_pending_apply != 0) {
                // WAL has acknowledged this sequence range but the matching
                // MemTable completion was not published. Freeze the generation:
                // even if a prefix was inserted, its sequence remains above the
                // contiguous read watermark; reopen replays the complete WAL batch.
                impl_->memtable_apply_failed_.store(true, std::memory_order_release);
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
            }
            // Once the batch watermark is published, all remaining operations
            // are optional statistics/rotation/scheduling. Do not report an
            // acknowledged write as failed if one of those operations throws.
            return batch_completed ? Status::OK() : Status(Code::kIOError);
        }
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
        // WR-D1 test hook: deterministically hold this completion unpublished.
        // Entered with no WAL locks held (Append/AppendBatch already returned)
        // and before watermark_mu_, so other writers can reserve, append and
        // complete higher ranges while this one lags. One-shot; released by
        // ReleasePausedCompletionForTesting.
        if (g_pause_next_completion.exchange(false, std::memory_order_acq_rel)) {
            std::unique_lock pause_lk(g_completion_pause_mu);
            g_completion_pause_entered.store(true, std::memory_order_release);
            g_completion_pause_cv.notify_all();
            g_completion_pause_cv.wait(pause_lk, [] {
                return g_completion_pause_release.load(std::memory_order_acquire);
            });
        }
        std::lock_guard lk(impl_->watermark_mu_);
        // Every caller owns a pre-reserved slot. Decrement while holding the
        // same mutex used by new reservations, preserving the capacity invariant.
        if (impl_->completion_slots_inflight_ > 0)
            --impl_->completion_slots_inflight_;
        if (g_fail_next_completion_after_slot_release.exchange(
            false, std::memory_order_acq_rel))
            throw std::bad_alloc();
        if (last > impl_->seq_.load(std::memory_order_relaxed))
            impl_->seq_.store(last, std::memory_order_release);
        // 与水位相接（含正好接上、以及已经落在水位左侧的区间）直接前进。
        // 这是单线程和顺序完成的快路径，不进挂起表。
        if (first <= impl_->next_expected_) {
            if (last + 1 > impl_->next_expected_) impl_->next_expected_ = last + 1;
        }
        else {
            // Capacity was reserved before the corresponding WAL sequence range
            // was issued. This insert shifts trivial pairs but cannot allocate.
            auto it = impl_->completed_ranges_.begin();
            while (it != impl_->completed_ranges_.end() && it->first < first) ++it;
            impl_->completed_ranges_.insert(it, std::make_pair(first, last));
        }
        // 循环意图: 从水位边界起吸收所有已就绪的连续区间；遇到空洞即停。
        while (!impl_->completed_ranges_.empty() &&
            impl_->completed_ranges_.front().first <= impl_->next_expected_) {
            if (impl_->completed_ranges_.front().second + 1 > impl_->next_expected_)
                impl_->next_expected_ = impl_->completed_ranges_.front().second + 1;
            impl_->completed_ranges_.erase(impl_->completed_ranges_.begin());
        }
        impl_->completed_seq_.store(impl_->next_expected_ - 1, std::memory_order_release);
        // WR-D1: wake implicit readers waiting for the watermark to cover
        // their own acknowledged writes. Notifying under watermark_mu_ is
        // safe: waiters re-check the predicate under the same mutex.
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
    Status DB::AwaitReadYourWrites(uint64_t* watermark) {
        uint64_t needed = 0;
        {
            std::lock_guard ryw_lk(impl_->ryw_mu_);
            auto it = impl_->ryw_seq_.find(std::this_thread::get_id());
            if (it != impl_->ryw_seq_.end()) needed = it->second;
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
                // Bounded wait as a liveness safety net: watermark advances
                // notify ryw_cv_ for low latency, but not every freeze site
                // notifies it. Re-checking every 10ms guarantees a frozen or
                // closing DB exits this wait fail-closed instead of hanging.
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
        // Use the contiguous completed prefix, not seq_'s greatest completed
        // batch. Concurrent WriteBatch calls may finish out of order; seq_ can
        // cross an unfinished lower range and expose only part of that batch.
        // GetAtSequence pins the SuperVersion first, then samples this watermark.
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

        // Pin the read view before sampling the implicit completed-prefix
        // boundary, so the sequence and the retained mem/Version set agree.
        auto unref_view = [](SuperVersion* view) noexcept {
            if (view) view->Unref();
        };
        std::unique_ptr<SuperVersion, decltype(unref_view)> view_guard(
            impl_->version_mgr_.GetReadView(), unref_view);
        SuperVersion* sv = view_guard.get();
        // WR-D1: implicit MultiGet waits for this thread's own acknowledged
        // writes to be covered by the contiguous watermark (fail-closed on a
        // frozen write path); the per-key Status channel carries the error.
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
                // MultiGet has a per-key Status channel. Preserve the rest of the
                // batch and translate a key-local allocation/read exception into
                // an error for this key; view_guard still owns the shared pin.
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
        // Pin the view first. A later compaction may discard history in its newly
        // published Version, but this reference retains the exact older Version
        // and memtables needed by the read. Sampling the boundary before pinning
        // would let a concurrent flush+compaction publish a newer view that has
        // already discarded versions needed by that older boundary.
        auto unref_view = [](SuperVersion* view) noexcept {
            if (view) view->Unref();
        };
        std::unique_ptr<SuperVersion, decltype(unref_view)> view_guard(
            impl_->version_mgr_.GetReadView(), unref_view);
        SuperVersion* sv = view_guard.get();
        if (g_fail_next_point_read_for_testing.exchange(
                false, std::memory_order_acq_rel))
            throw std::bad_alloc();
        // WR-D1: implicit reads wait (holding only the view pin, no write lock)
        // until the contiguous completed watermark covers this thread's own
        // acknowledged writes, then use that watermark. The pin precedes the
        // sample, so every sequence <= the boundary remains visible in the
        // pinned view. Explicit Snapshot reads keep their immutable sequence.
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
        // Snapshot registration is serialized against both write-side operand
        // pruning and compaction. Compaction holds snapshot_compaction_mu_ shared
        // from snapshot capture through commit; exclusive acquisition here prevents
        // a snapshot from being registered in the middle of a filter/compaction run.
        std::unique_lock compaction_gate(impl_->snapshot_compaction_mu_);
        std::unique_lock write_gate(impl_->write_mu_);
        // WR-D1: a snapshot created after this thread's confirmed write must
        // include that write. Wait for the contiguous watermark to cover the
        // thread's acknowledged bound before fixing the snapshot sequence.
        // Lock order is snapshot_compaction_mu_ -> write_mu_ -> watermark_mu_;
        // CompleteSequenceRange only takes watermark_mu_, so the wait cannot
        // deadlock. If the write path froze, throw fail-closed instead of
        // handing out a snapshot that might miss the thread's own write.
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
        // Pin the data view before sampling its sequence boundary. If the
        // watermark were sampled first, a concurrent flush+compaction could
        // publish a newer view that has already discarded versions needed by
        // that older boundary. The pinned SuperVersion keeps the corresponding
        // memtables and Version alive while the iterator is consumed.
        auto unref_view = [](SuperVersion* view) noexcept {
            if (view) view->Unref();
        };
        std::unique_ptr<SuperVersion, decltype(unref_view)> view_guard(
            impl_->version_mgr_.GetReadView(), unref_view);
        // WR-D1: an iterator created after this thread's confirmed write must
        // see that write. Wait for the watermark under the view pin only; a
        // frozen write path throws fail-closed rather than yielding a stale scan.
        uint64_t implicit_watermark = 0;
        if (!snap) {
            Status ryw = AwaitReadYourWrites(&implicit_watermark);
            if (!ryw.ok()) throw std::runtime_error(ryw.ToString());
        }
        const uint64_t seq = snap ? snap->Sequence() : implicit_watermark;
        auto it = std::unique_ptr<DBIterator>(
            new DBIterator(view_guard.get(), seq, {}, impl_->merge_op_));
        view_guard.release();  // DBIterator now owns the SuperVersion reference.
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
        // WR-D1: same read-your-writes barrier as NewIterator.
        uint64_t implicit_watermark = 0;
        if (!snap) {
            Status ryw = AwaitReadYourWrites(&implicit_watermark);
            if (!ryw.ok()) throw std::runtime_error(ryw.ToString());
        }
        const uint64_t seq = snap ? snap->Sequence() : implicit_watermark;
        auto it = std::unique_ptr<DBIterator>(
            new DBIterator(view_guard.get(), seq, prefix, impl_->merge_op_));
        view_guard.release();  // DBIterator now owns the SuperVersion reference.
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
        // WR-D6: a frozen background path must not let writers park in the
        // capacity wait behind maintenance that will never drain the queue.
        if (impl_->bg_error_.load(std::memory_order_acquire))
            return Status::IOError("background maintenance failed; reopen for recovery");
        if (impl_->opt_.lock_free_backpressure) {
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
        std::unique_lock lk(impl_->memtable_mu_);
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
            impl_->memtable_cv_.wait_for(lk, std::chrono::milliseconds(50), below_stop);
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
                impl_->memtable_cv_.wait_for(lk,
                    std::chrono::milliseconds(impl_->opt_.write_slowdown_delay_ms), backlog_below);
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
        if (impl_->opt_.async_rotation_io) { rotate_serial_lk.lock(); }
        std::unique_lock write_lk(impl_->write_mu_, std::defer_lock);
        if (!impl_->opt_.async_rotation_io) { write_lk.lock(); }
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
            std::lock_guard lk(impl_->memtable_mu_);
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
            std::lock_guard number_lock(impl_->file_number_mu_);
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            st = impl_->versions_.NewFileNumber(&new_log_number);
        }
        if (!st.ok()) return st;

        // 先持久化空 segment 0 与目录项，再提交 generation 创建事件；
        // 只有 MANIFEST 提交后才启动 WAL 的预建/Sync 回调，保证回调能验证代际。
        std::unique_ptr<WAL> new_wal;
        st = impl_->CreateTrackedWalGeneration(new_log_number, last_sequence + 1,
            impl_->versions_.WalLegacyMaxGeneration(), false, &new_wal);
        if (!st.ok()) return st;

        {
            // 异步路径在此刻才取独占锁：I/O 已经做完，临界区只剩指针替换。
            if (impl_->opt_.async_rotation_io) { write_lk.lock(); }
            if (impl_->memtable_apply_failed_.load(std::memory_order_acquire)) {
                // 保留整个未提交的空 WAL 代际，避免仅删除段 0 后留下段号空洞。
                new_wal.reset();
                return Status::IOError(
                    "refusing memtable rotation after partial WAL batch apply; reopen for recovery");
            }
            std::lock_guard lk(impl_->memtable_mu_);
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

            // Stage every potentially allocating object before changing the live
            // memtable/WAL state. If view construction or RCU retirement reservation
            // fails, the old mutable table and active WAL remain untouched.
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
                // Stop the old budget-sync worker and obtain its final Sync status
                // before publishing the new view or retiring the old WAL object.
                // A destructor cannot propagate a failed final Sync to the DB.
                if (impl_->wal_) {
                    old_wal_sync_stopped = true;
                    st = impl_->wal_->StopAndSync();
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
                }
                if (impl_->opt_.collect_write_path_stats && impl_->wal_)
                    old_wal_stats = impl_->wal_->GetWriteStats();

                // Publish the complete future read view first. Readers may observe
                // it immediately; writers and maintenance are excluded by the
                // write_mu_/memtable_mu_ locks until the no-throw state commit below.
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

            // No allocation is permitted below this point: queue capacity and the
            // next mutable table were prepared above; shared_ptr/unique_ptr moves
            // and scalar/atomic updates form the commit section.
            impl_->immutable_mems_.push_back({ old, old_log_number, sealed_sequence,
                impl_->opt_.collect_write_path_stats ? SteadyNowMs() : 0 });
            impl_->immutable_count_.store(impl_->immutable_mems_.size(), std::memory_order_release);
            impl_->immutable_bytes_.fetch_add(old->Bytes(), std::memory_order_release);
            size_t queue_size = impl_->immutable_mems_.size();
            size_t peak = impl_->stats_.immutable_memtables_peak.load(std::memory_order_relaxed);
            while (peak < queue_size && !impl_->stats_.immutable_memtables_peak.compare_exchange_weak(
                peak, queue_size, std::memory_order_relaxed)) {
            }
            // Transfer the pre-sampled old WAL statistics without invoking
            // any potentially throwing operation after the view was published.
            if (impl_->opt_.collect_write_path_stats && impl_->wal_) {
                impl_->stats_.wal_mutex_wait_ns.fetch_add(old_wal_stats.mutex_wait_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_queue_wait_ns.fetch_add(old_wal_stats.queue_wait_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_append_io_ns.fetch_add(old_wal_stats.append_io_ns,
                    std::memory_order_relaxed);
                impl_->stats_.wal_sync_ns.fetch_add(old_wal_stats.sync_ns,
                    std::memory_order_relaxed);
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
            // The staged SuperVersion is already current; the live DB pointers
            // now match it before either lock is released.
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
        const Options build_opt = TableBuildOptions(0);
        auto builder = std::make_unique<TableBuilder>(path, build_opt);
        builder->SetRateLimiter(&impl_->rate_limiter_);   // C.2 后台写限速（0=不限）
        auto cleanup_output = [&] {
            builder.reset();
            Status cleanup = FileSystem::Default()->DeleteFile(path);
            if (!cleanup.ok() && !cleanup.IsNotFound())
                std::fprintf(stderr, "[lsm] failed to remove incomplete SST: %s\n",
                    cleanup.ToString().c_str());
        };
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
            // Meta-only SSTs still need a user-key interval in Version metadata.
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
        // 三个错误分支统一走 cleanup_output：收尾失败 / SyncDir 失败 /
        // reader 打开失败都删半成品，绝不把不完整文件留给提交阶段。
        // defer_sync: 内容收尾后把设备落盘推迟给调用方（批量集中同步）；
        // 默认路径 Finish 立即落盘，与历史行为逐字节一致。
        Status st = defer_sync ? builder->FinishUnsynced() : builder->Finish();
        if (!st.ok()) { cleanup_output(); return st; }
        st = FileSystem::Default()->SyncDir(impl_->opt_.db_path);
        if (!st.ok()) { cleanup_output(); return st; }
        auto reader = TableReader::Open(path, impl_->block_cache_, impl_->opt_.use_mmap_reads,
            impl_->opt_.use_direct_io_reads);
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
            // Serialize the durable VersionEdit with the matching immutable-queue
            // transition and SuperVersion publication. If compaction published
            // between LogAndApply and queue removal, the same batch could appear
            // both in the new SST Version and in the still-queued immutable view
            // (Merge operands would then be applied twice).
            std::lock_guard lk(impl_->memtable_mu_);
            if (impl_->immutable_mems_.empty() ||
                impl_->immutable_mems_.front().memtable != pending.memtable)
                return Status::Corruption("immutable flush queue changed unexpectedly");

            // Keep segment/Sync callbacks ordered with the replay-floor advance.
            std::lock_guard<std::mutex> metadata_lock(impl_->wal_metadata_mu_);
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                st = Status::IOError("reopen required");
            else {
                st = impl_->AddWalObsoleteGenerations(&edit, next_log_number);
                if (st.ok()) st = impl_->versions_.LogAndApply(&edit, { reader });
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
                impl_->immutable_mems_.erase(impl_->immutable_mems_.begin());
                impl_->immutable_count_.store(impl_->immutable_mems_.size(), std::memory_order_release);
                impl_->immutable_bytes_.fetch_sub(pending.memtable->Bytes(), std::memory_order_release);
                if (!PublishSuperVersionLocked())
                    st = Status::IOError("reopen required");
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
        st = CleanupObsoleteWals(next_log_number);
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
                        j.build_status = j.builder->SyncAndClose();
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
                    // Thread creation is an optimization, not a correctness
                    // requirement. Already-started workers keep running; the
                    // calling thread helps drain the remaining jobs below.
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
                    // Keep compaction from publishing a view that contains both
                    // this committed SST and the immutable table being retired.
                    std::lock_guard lk(impl_->memtable_mu_);
                    if (impl_->immutable_mems_.empty() ||
                        impl_->immutable_mems_.front().memtable != j.pending.memtable)
                        return Status::Corruption("immutable flush queue changed unexpectedly");
                    std::lock_guard<std::mutex> metadata_lock(impl_->wal_metadata_mu_);
                    if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                        return Status::IOError("reopen required");
                    st = impl_->AddWalObsoleteGenerations(&edit, j.next_log_number);
                    if (st.ok()) st = impl_->versions_.LogAndApply(&edit, { j.reader });
                    if (!st.ok()) return st;
                    *version_committed = true;
                    if (impl_->opt_.collect_write_path_stats && j.pending.enqueued_ms > 0) {
                        const int64_t delta_ms = SteadyNowMs() - j.pending.enqueued_ms;
                        if (delta_ms > 0)
                            impl_->stats_.immutable_publish_ns.fetch_add(
                                static_cast<uint64_t>(delta_ms) * 1000000ull,
                                std::memory_order_relaxed);
                    }
                    impl_->immutable_mems_.erase(impl_->immutable_mems_.begin());
                    impl_->immutable_count_.store(impl_->immutable_mems_.size(), std::memory_order_release);
                    impl_->immutable_bytes_.fetch_sub(j.pending.memtable->Bytes(), std::memory_order_release);
                    if (!PublishSuperVersionLocked())
                        return Status::IOError("reopen required");
                }
                impl_->memtable_cv_.notify_all();
                impl_->stats_.flushes.fetch_add(1, std::memory_order_relaxed);
                impl_->stats_.flush_bytes.fetch_add(j.size, std::memory_order_relaxed);
                return CleanupObsoleteWals(j.next_log_number);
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
                        Status st = j.builder->SyncAndClose();
                        j.builder.reset();
                        if (!st.ok()) {
                            // Prior jobs in this adaptive serial loop may already
                            // be committed and referenced by MANIFEST. Preserve them;
                            // only this job and all later jobs are still uncommitted.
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
                Status st = jobs[i].builder->SyncAndClose();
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
                // The VersionSet commit and immutable retirement are one view
                // transition with respect to compaction publication.
                std::lock_guard lk(impl_->memtable_mu_);
                if (impl_->immutable_mems_.empty() ||
                    impl_->immutable_mems_.front().memtable != j.pending.memtable)
                    return Status::Corruption("immutable flush queue changed unexpectedly");
                std::lock_guard<std::mutex> metadata_lock(impl_->wal_metadata_mu_);
                if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                    st = Status::IOError("reopen required");
                else {
                    st = impl_->AddWalObsoleteGenerations(&edit, j.next_log_number);
                    if (st.ok()) st = impl_->versions_.LogAndApply(&edit, { j.reader });
                }
                if (st.ok()) version_committed = true;
                if (!st.ok()) {
                    // Keep the queue unchanged; the caller applies the existing
                    // output cleanup policy after releasing memtable_mu_.
                }
                else {
                    if (impl_->opt_.collect_write_path_stats && j.pending.enqueued_ms > 0) {
                        const int64_t delta_ms = SteadyNowMs() - j.pending.enqueued_ms;
                        if (delta_ms > 0)
                            impl_->stats_.immutable_publish_ns.fetch_add(
                                static_cast<uint64_t>(delta_ms) * 1000000ull,
                                std::memory_order_relaxed);
                    }
                    impl_->immutable_mems_.erase(impl_->immutable_mems_.begin());
                    impl_->immutable_count_.store(impl_->immutable_mems_.size(), std::memory_order_release);
                    impl_->immutable_bytes_.fetch_sub(j.pending.memtable->Bytes(), std::memory_order_release);
                    if (!PublishSuperVersionLocked())
                        st = Status::IOError("reopen required");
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
            st = CleanupObsoleteWals(j.next_log_number);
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
            // WR-D6: frozen maintenance stops scheduling; only a successful
            // foreground drain (which clears bg_error_) or reopen resumes it.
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
                // WR-D6: an escaped exception may leave staging state partially
                // built; freeze writes exactly like an I/O failure.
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
                // WR-D6: rotation failure is part of the flush pipeline; freeze
                // writes like any other background maintenance I/O failure.
                impl_->bg_error_.store(true, std::memory_order_release);
                impl_->memtable_cv_.notify_all();
                impl_->background_cv_.notify_all();
                NotifyBackgroundError(Status::IOError(
                    "background rotation failed: " + st.ToString()));
                return false;
            }
        }

        // C2: impl_->flush_mu_ 获取等待计时（collect 关闭时零开销）。
        TimedFlushLock flush_lock(impl_->flush_mu_, impl_->stats_.flush_mutex_wait_ns,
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
    // Compaction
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
                // WR-D6: freeze writes on escaped compaction exceptions too.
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
        TimedCompactionLock lk(impl_->compaction_mu_, impl_->stats_.compaction_lock_hold_ns,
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
        // CompactLocked and its policy/temporary-job allocations may throw.
        // The scheduler catches that exception, but the in-flight accounting
        // must be released here on every exit so write backpressure cannot stick.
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
            // Temporary readers, compaction jobs and table metadata allocate.
            // RAII releases the lock and job-owned outputs remain recoverable.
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
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        // Keep the active-snapshot set stable from job preparation through commit.
        // TimedCompactionLock may release compaction_mu_ while parallel workers run;
        // this separate shared gate remains held and excludes GetSnapshot registration.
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
            auto inputs = impl_->policy_->PickCompaction(*current, pick_opt, max_tasks);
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

                    // Resource exhaustion while creating helper threads must not
                    // unwind through joinable std::thread objects (which terminates
                    // the process). Already-started workers continue; the caller
                    // executes this and all remaining jobs inline, then joins them.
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
            // 文件号不变、内容不变；末序号随元数据透传（tag6）。
            edit.AddFile(input.to_level, num, meta->smallest_ikey,
                meta->largest_ikey, meta->file_size, meta->last_sequence);
            // 不推进 last_sequence。它是「已刷进 SST 的水位」，只由 flush 按
            // 该表自己的末序号写入。compaction 期间 memtable 里还有更大的
            // 序号；写进去会让恢复把尚未进 SST 的 WAL 记录当成已固化而跳过。
            Status st;
            {
                std::lock_guard lk(impl_->memtable_mu_);
                if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                    return Status::IOError("reopen required");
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
        if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
            return Status::IOError("reopen required");
        const auto& input = job->input;
        auto& outputs = job->outputs;
        // 关键: 提交前先 SyncDir 固化输出文件目录项；失败则删全部输出回滚
        // （尚未提交，输入文件仍在版本中，删除输出是安全的）。
        Status st = FileSystem::Default()->SyncDir(impl_->opt_.db_path);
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
            auto r = TableReader::Open(path, impl_->block_cache_, impl_->opt_.use_mmap_reads,
                impl_->opt_.use_direct_io_reads);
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
                m.smallest_ikey, m.largest_ikey, m.file_size, m.last_sequence);
        }
        // Serialize the MANIFEST commit with flush's immutable-queue transition.
        // A flush may publish this committed Version even before this compaction
        // round reaches its final coalesced SuperVersion installation.
        {
            std::lock_guard lk(impl_->memtable_mu_);
            if (impl_->superversion_publish_failed_.load(std::memory_order_acquire))
                return Status::IOError("reopen required");
            // 同 trivial move：归并不抬高已刷盘水位（见上）。
            st = impl_->versions_.LogAndApply(&edit, out_readers);
        }
        if (!st.ok()) {
            std::fprintf(stderr,
                "[DoCompaction] LogAndApply FAILED (L%d→L%d); preserving inputs and outputs: %s\n",
                input.from_level, input.to_level, st.ToString().c_str());
            return st;
        }
        // 清理旧 SST：先逐出缓存块再删文件；删除失败只告警（孤儿可被恢复识别）。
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
            return Status(Code::kIOError);
        if (impl_->memtable_apply_failed_.load(std::memory_order_acquire))
            return Status(Code::kIOError);
        // WR-D6: 前台 Flush 是冻结态的显式恢复入口——bg_error_ 时不拒绝，
        // 允许调用方在瞬时故障消除后重试排空积压；成功排空即清除冻结。
        // 前台失败不置冻结：错误已直接返回给调用方，且 WAL 仍是完好的
        // 持久化来源（后台失败才需要粘滞态替调用方把关）。
        try {
            Status st = RotateMemtable();
            if (!st.ok()) return st;
            // C2: impl_->flush_mu_ 获取等待计时（与后台工单同一计数器）。
            TimedFlushLock flush_lock(impl_->flush_mu_, impl_->stats_.flush_mutex_wait_ns,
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
                if (!st.ok()) return st;
            }
        }
        catch (...) {
            // Flush can allocate while staging builders, versions or vectors.
            // The commit paths preserve WAL/SSTs according to commit uncertainty;
            // surface a Status rather than leaking bad_alloc through the API.
            return Status(Code::kIOError);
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
        // Serialize before inspecting/creating the target directory. Otherwise two
        // concurrent calls to the same empty path can both pass GetChildren before
        // either publishes files, then the second call may overwrite the first.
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
            // Persist each newly-created path component in its containing
            // directory. The final SyncDir(parent) after the publish rename
            // persists the checkpoint directory entry itself; without syncing
            // the ancestors, a successful return could still lose an
            // intermediate directory name after a crash.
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
            // Persist best-effort cleanup. If this also fails, the caller
            // must treat "<dir>.tmp" as unusable and remove it before retry.
            Status cleanup_sync = fs->SyncDir(parent_dir);
            if (!cleanup_sync.ok())
                std::fprintf(stderr, "[Checkpoint] cleanup directory sync failed: %s\n",
                    cleanup_sync.ToString().c_str());
            return err;
        };

        // Close write admission at a shared-mutex boundary. Existing writers drain
        // before checkpoint_active_ is published; later writers release their
        // shared lock and wait until the checkpoint has a complete durable image.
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

        // Flush after closing admission: all writes completed before the gate
        // are now in SSTs; no later write can mutate the WAL inventory copied below.
        Status st = Flush();
        if (!st.ok()) return fail(st);

        // 冻结布局：checkpoint gate 阻止新写入；compaction_mu_ 挡归并（防 SST 被删），
        // flush_mu_ 挡后台刷盘（防元数据在复制窗口内变动）。检查点创建期间写者等待，
        // 避免将 Flush 之后的 WAL 元数据与空 WAL 占位文件拼成不一致快照。
        // C2: 冻结段两把锁同样计时；声明顺序保持 compaction→flush 锁序。
        TimedCompactionLock comp_lk(impl_->compaction_mu_, impl_->stats_.compaction_lock_hold_ns,
            impl_->opt_.collect_write_path_stats);
        TimedFlushLock flush_lk(impl_->flush_mu_, impl_->stats_.flush_mutex_wait_ns,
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
            // Legacy checkpoint: keep the historical single-WAL placeholder.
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
                // Best-effort, allocation-contained cleanup of the temporary
                // directory created by this attempt. The published target is
                // never touched here (owns_tmp_directory is cleared before the
                // parent sync); a pre-existing empty target dir is retained.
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
                // WR-D6: frozen maintenance keeps RCU reclamation alive (readers
                // may still hold retired views) but stops flush/compaction ticks
                // until a foreground drain clears the freeze or the DB reopens.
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
                // The maintenance loop allocates while probing compaction policies
                // and scheduling work. Memory pressure must not escape the jthread;
                // the next timed iteration retries from the currently committed state.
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

    // Explicit live-SST scan of one immutable Version snapshot. Shared TableReader
    // ownership keeps its OS file handle/mapping alive if concurrent compaction
    // removes the pathname. Requested modes that do not complete are not reported
    // as proven. Obsolete WAL, an isolated MemTable oracle and an external
    // reference model stay explicitly unchecked.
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

                    // MANIFEST bounds may conservatively include a wider range, but
                    // must never exclude a point key, range-tombstone endpoint or merge key.
                    if (CompareUserKeys(UserKeyOf(Slice(meta.smallest_ikey)),
                            UserKeyOf(Slice(actual_smallest))) > 0 ||
                        CompareUserKeys(UserKeyOf(Slice(meta.largest_ikey)),
                            UserKeyOf(Slice(actual_largest))) < 0)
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
            append_kv("block_cache_hits", s.block_cache_hits);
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
            const uint64_t sum = wp.capacity_wait_ns + wp.write_lock_wait_ns +
                wp.wal_append_ns + wp.memtable_lock_wait_ns + wp.memtable_add_ns +
                wp.rotation_ns;
            const double d = sum > 0 ? static_cast<double>(sum) : 1.0;
            std::snprintf(buf, sizeof(buf),
                "capacity_pct=%.1f\nwal_pct=%.1f\nadd_pct=%.1f\nrotation_pct=%.1f\n",
                100.0 * wp.capacity_wait_ns / d, 100.0 * wp.wal_append_ns / d,
                100.0 * wp.memtable_add_ns / d, 100.0 * wp.rotation_ns / d);
            out += buf;
            append_kv("background_flushes", wp.background_flushes);
        } else if (name == "lsm.compaction") {
            append_kv("compaction_input_bytes", s.compaction_input_bytes);
            append_kv("compaction_output_bytes", s.compaction_output_bytes);
            const double wa = s.user_write_bytes > 0
                ? static_cast<double>(s.compaction_output_bytes) / s.user_write_bytes : 0.0;
            std::snprintf(buf, sizeof(buf), "write_amplification=%.3f\n", wa);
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
            append_kv("pending_compaction_bytes", s.pending_compaction_bytes);
            append_kv("write_stops", s.write_stops);
            append_kv("compaction_queue_depth", s.compaction_queue_depth);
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
            // User-supplied observers must never unwind through a pool worker.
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
    Stats DB::GetStats() const {
        Stats s;
        s.puts = impl_->stats_.puts.load(std::memory_order_relaxed);
        s.gets = impl_->stats_.gets.load(std::memory_order_relaxed);
        s.flushes = impl_->stats_.flushes.load(std::memory_order_relaxed);
        s.compactions = impl_->stats_.compactions.load(std::memory_order_relaxed);
        s.write_slowdowns = impl_->stats_.write_slowdowns.load(std::memory_order_relaxed);
        s.write_stops = impl_->stats_.write_stops.load(std::memory_order_relaxed);
        s.immutable_memtables_peak = impl_->stats_.immutable_memtables_peak.load(
            std::memory_order_relaxed);
        s.write_path.capacity_wait_ns = impl_->stats_.capacity_wait_ns.load(std::memory_order_relaxed);
        s.write_path.write_lock_wait_ns = impl_->stats_.write_lock_wait_ns.load(std::memory_order_relaxed);
        s.write_path.wal_append_ns = impl_->stats_.wal_append_ns.load(std::memory_order_relaxed);
        s.write_path.memtable_lock_wait_ns = impl_->stats_.memtable_lock_wait_ns.load(std::memory_order_relaxed);
        s.write_path.memtable_add_ns = impl_->stats_.memtable_add_ns.load(std::memory_order_relaxed);
        s.write_path.rotation_ns = impl_->stats_.rotation_ns.load(std::memory_order_relaxed);
        s.write_path.background_flush_ns = impl_->stats_.background_flush_ns.load(std::memory_order_relaxed);
        s.write_path.background_flushes = impl_->stats_.background_flushes.load(std::memory_order_relaxed);
        s.write_path.flush_mutex_wait_ns = impl_->stats_.flush_mutex_wait_ns.load(std::memory_order_relaxed);
        s.write_path.immutable_publish_ns = impl_->stats_.immutable_publish_ns.load(std::memory_order_relaxed);
        s.write_path.compaction_lock_hold_ns =
            impl_->stats_.compaction_lock_hold_ns.load(std::memory_order_relaxed);
        {
            // 共享锁保障 impl_->wal_ 指针读取与轮转的独占替换互斥。
            std::shared_lock write_lk(impl_->write_mu_);
            const auto wal_stats = impl_->wal_ ? impl_->wal_->GetWriteStats() : WAL::WriteStats{};
            s.write_path.wal_mutex_wait_ns = impl_->stats_.wal_mutex_wait_ns.load(std::memory_order_relaxed) +
                wal_stats.mutex_wait_ns;
            s.write_path.wal_queue_wait_ns = impl_->stats_.wal_queue_wait_ns.load(std::memory_order_relaxed) +
                wal_stats.queue_wait_ns;
            s.write_path.wal_append_io_ns = impl_->stats_.wal_append_io_ns.load(std::memory_order_relaxed) +
                wal_stats.append_io_ns;
            s.write_path.wal_sync_ns = impl_->stats_.wal_sync_ns.load(std::memory_order_relaxed) +
                wal_stats.sync_ns;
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
        s.block_cache_hits = EngineCounters::block_cache_hits.load(std::memory_order_relaxed);
        s.prefetch_blocks = EngineCounters::prefetch_blocks.load(std::memory_order_relaxed);
        s.prefetch_bytes = EngineCounters::prefetch_bytes.load(std::memory_order_relaxed);
        s.io_overlap_events = impl_->stats_.overlap_events.load(std::memory_order_relaxed);
        // B.3: 活跃快照数（注册表持锁计数）；长期不降 = 快照泄漏信号。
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
            s.flush_queue_depth = impl_->scheduler_->FlushQueued();
            // compaction 深度 = 排队 + 在途(0/1)，与背压 backlog 同口径。
            s.compaction_queue_depth = impl_->scheduler_->CompactionQueued() +
                (impl_->compaction_inflight_.load(std::memory_order_relaxed) ? 1 : 0);
        }
        return s;
    }

} // namespace lsm
