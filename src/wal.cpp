// ============================================================================
// 文件：wal.cpp —— 预写日志实现：v2 磁盘格式 + leader/follower 组提交
//
// 运行逻辑总览：
//   写者持 mu_ 领取票号 → direct_encode 开启时全部记录在锁外编码
//   （kParallelEncodeBytes=0 使阈值分支覆盖所有记录），关闭时 legacy 路径
//   全部在锁内编码 → 按 append_ticket_ 顺序接进批缓冲 →
//   无 leader 时自己成为 leader，swap 走整批，
//   释放 mu_ 做一次 Append(+Sync) → 回锁推进 flushed/failed 水位并发布 →
//   等待者按票号判定成败返回。协议细节与两条等待路径见 wal.h 类前注释。
//
// ★ 磁盘格式（v2）禁改：test_p1 逐字节守护。
//   外层头 8 字节：u32 len(最高位=v2 标志) | u32 crc32c(payload)
//   payload：marker(0xFF) | version(2) | type | u64 seq | u32 klen | u32 vlen | key | value
//   兼容 legacy 无标志记录（恢复路径按 len 最高位区分）。
// ============================================================================
#include "lsm/wal.h"
#include "lsm/buffered_writable_file.h"
#include "lsm/crc32c.h"
#include "lsm/env.h"
#include "port/port.h"
#include "wal_internal.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <thread>
#include <utility>

// Windows.h（经 port.h/env.h 间接包含）把 DeleteFile 宏展开为 DeleteFileA/W，
// 与 FileSystem::DeleteFile 方法名冲突。此处取消宏定义，恢复方法名。
#ifdef _WIN32
#ifdef DeleteFile
#undef DeleteFile
#endif
#endif

namespace lsm {
    using namespace wal_detail;

    namespace {

        // 从 WAL-<代际>.log 或 WAL-<代际>_<段号>.log 拆出茎和段号。
        // 其它名字（wal.log、budget.wal）不能换段，恢复逻辑认不出旁路文件。
        void DescribeWalPath(const std::string& path, std::string* stem,
            uint32_t* index, bool* switchable) {
            *index = 0;
            *switchable = false;
            *stem = path;
            const auto slash = path.find_last_of("/\\");
            const std::string dir = slash == std::string::npos
                ? std::string() : path.substr(0, slash + 1);
            const std::string name = slash == std::string::npos
                ? path : path.substr(slash + 1);
            constexpr const char* kSuffix = ".log";
            if (name.size() <= 8 || name.compare(name.size() - 4, 4, kSuffix) != 0)
                return;
            if (name.compare(0, 4, "WAL-") != 0) return;
            const std::string body = name.substr(0, name.size() - 4);
            const char* begin = body.data() + 4;
            const char* end = body.data() + body.size();
            uint64_t generation = 0;
            const auto parsed = std::from_chars(begin, end, generation);
            if (parsed.ec != std::errc{}) return;
            uint32_t segment = 0;
            if (parsed.ptr != end) {
                if (*parsed.ptr != '_') return;
                const auto segment_parsed = std::from_chars(parsed.ptr + 1, end, segment);
                if (segment_parsed.ec != std::errc{} || segment_parsed.ptr != end ||
                    segment == 0)
                    return;
            }
            *switchable = true;
            *index = segment;
            *stem = dir + "WAL-" + std::to_string(generation);
        }

        bool IsGenerationPath(const std::string& path, uint64_t generation) {
            if (generation == 0) return false;
            std::string stem;
            uint32_t segment = 0;
            bool switchable = false;
            DescribeWalPath(path, &stem, &segment, &switchable);
            const auto slash = path.find_last_of("/\\");
            const std::string directory = slash == std::string::npos
                ? std::string() : path.substr(0, slash + 1);
            return switchable &&
                stem == directory + "WAL-" + std::to_string(generation);
        }

        std::string ParentDir(const std::string& stem) {
            const auto pos = stem.find_last_of("/\\");
            if (pos == std::string::npos || pos == 0) return ".";
            return stem.substr(0, pos);
        }



        // 小端序追加 u32（逐字节移位，跨平台字节序一致）。
        void PutU32LE(std::string* out, uint32_t value) {
            for (unsigned shift = 0; shift < 32; shift += 8)
                out->push_back(static_cast<char>((value >> shift) & 0xFF));
        }

        // 小端序追加 u64。
        void PutU64LE(std::string* out, uint64_t value) {
            for (unsigned shift = 0; shift < 64; shift += 8)
                out->push_back(static_cast<char>((value >> shift) & 0xFF));
        }

        // 距 start 的纳秒数（steady_clock 不受系统时间调整影响）。
        inline uint64_t NanosSince(std::chrono::steady_clock::time_point start) {
            return static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - start).count());
        }

        // 每线程复用的编码缓冲。CRC 和字节拼装在组提交锁外完成，
        // 不能每条记录都 new 一块；clear 保留 capacity。
        std::string& WalEncodeBuf() {
            static thread_local std::string buf;
            buf.clear();
            return buf;
        }

        // B18 测试钩子状态（进程级一次性，风格同 db.cpp 的 WR-D1 完成登记
        // 暂停钩子）。默认全 false，生产路径仅多一次 relaxed 原子读。
        std::atomic<bool> g_pause_next_boundary{ false };
        std::atomic<bool> g_boundary_pause_entered{ false };
        std::atomic<bool> g_boundary_pause_release{ false };
        std::mutex g_boundary_pause_mu;
        std::condition_variable g_boundary_pause_cv;
    }

    // ============================================================================
    // WAL
    //
    // ★ 打开用 NewAppendableFile（不截断），轮转换新 WAL 时新建文件
    // ============================================================================

    WAL::WAL(std::string path, bool sync, uint64_t initial_sequence)
        : WAL(std::move(path), sync, initial_sequence, false) {
    }

    WAL::WAL(std::string path, bool sync, uint64_t initial_sequence,
        bool collect_write_path_stats)
        : WAL(std::move(path), sync, initial_sequence, collect_write_path_stats, Tuning{}) {
    }

    WAL::WAL(std::string path, bool sync, uint64_t initial_sequence,
        bool collect_write_path_stats, const Tuning& tuning)
        : WAL(std::move(path), sync, initial_sequence, collect_write_path_stats,
            tuning, false) {
    }

    // B.6 只读重放构造：read_only=true 时跳过 NewAppendableFile——该调用是
    // OPEN_ALWAYS，会创建缺失文件或改动目录项，违反只读打开"零文件改动"契约。
    // file_ 保持 nullptr，Append/AppendBatch 的既有 "!file_" 守卫直接拒写。
    WAL::WAL(std::string path, bool sync, uint64_t initial_sequence,
        bool collect_write_path_stats, const Tuning& tuning, bool read_only,
        MetadataCallbacks metadata_callbacks)
        : path_(std::move(path)), sync_(sync),
        collect_write_path_stats_(collect_write_path_stats),
        tuning_(tuning),
        metadata_callbacks_(std::move(metadata_callbacks)),
        next_sequence_(initial_sequence) {
        cas_flushed_seq_.store(initial_sequence - 1, std::memory_order_relaxed);
        // 带序号 tail：CAS 路径的 seq 由入队序号分配，基线 = initial_sequence-1，
        // 首个 PushReserve 的 seq = initial_sequence（与 next_sequence_ 口径一致）。
        cas_queue_.SetBaseSeq(initial_sequence - 1);
        // hardware_concurrency() 可能进入平台查询路径，不能对每条 WAL 写重复调用。
        // 自适应窗口只在初始化时缓存一次；0 仍由纯策略函数按单核保守处理。
        if (tuning_.cas_batch_adaptive)
            cas_batch_hardware_threads_ = std::thread::hardware_concurrency();
        // WAL 编码是高频热路径；按 DB 选项采样，Flush/Sync 等 I/O 阶段保持全量。
        encoding_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        group_commit_wait_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        metadata_commit_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        cas_batch_wait_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        cas_hole_wait_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        cas_node_acquire_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        cas_node_recycle_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        cas_enqueue_reserve_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        cas_enqueue_link_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        cas_queue_drain_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        cas_batch_assemble_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        io_mutex_wait_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        batch_buffer_build_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        prepare_write_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        durable_boundary_duration_.SetSamplingInterval(tuning_.stats_sample_every);
        DescribeWalPath(path_, &segment_stem_, &segment_index_, &segment_switch_);
        opened_index_ = segment_index_;
        if (read_only) {
            // 只读重放只需要 Recover（内部自开随机读句柄），无需任何写侧状态。
            return;
        }
        if (tuning_.cas_leader) cas_io_buf_.reserve(2u * 65536u);
        open_status_ = FileSystem::Default()->NewAppendableFile(path_, &file_);
        if (!open_status_.ok()) last_error_ = open_status_;
        // 缓冲装饰器：聚合小批写入减少系统调用；Sync 前必排空，落盘语义不变。
        else if (tuning_.write_buffer_bytes > 0)
            file_ = std::make_unique<BufferedWritableFile>(std::move(file_),
                tuning_.write_buffer_bytes);
        if (file_ && tuning_.preallocate_bytes > 0)
            file_->SetPreallocation(tuning_.preallocate_bytes);
        // 在启动 sync_thread_ 之前完成所有可能抛异常的缓冲分配。
        // 若线程启动后构造过程发生异常展开，jthread 析构函数会请求其 stop_token，
        // 但 SyncLoop 等待的是 stop_sync_ + sync_cv_，
        // 不会观察该 token。
        pending_.reserve(64);
        batch_scratch_.reserve(64);
        budget_mode_ = tuning_.sync_interval_us > 0 || tuning_.bytes_per_sync > 0;
        // 活动文件打开失败时不得启动段准备：否则可能在缺少 0 号段时
        // 就创建 WAL-<generation>_1.log，污染恢复过程。
        if (budget_mode_ && file_)
            // 异常兜底：线程函数逃逸异常会直接 std::terminate。记粘性错误
            //（后续 FlushBatch/Sync 会上报）并停线程，写路径退化为报错而非崩溃。
            // last_error_ 与其他线程（DrainCas 加锁写、AppendCasLeader 加锁读）
            // 共享，必须持 mu_ 写，避免 Status 数据竞争。
            sync_thread_ = std::jthread([this] {
                try { SyncLoop(); }
                catch (const std::exception&) {
                    {
                        std::lock_guard<std::mutex> lk(mu_);
                        last_error_ = Status(Code::kIOError);
                    }
                    sync_thread_failed_.store(true, std::memory_order_release);
                    stop_sync_.store(true, std::memory_order_release);
                    sync_cv_.notify_all();
                } catch (...) {
                    {
                        std::lock_guard<std::mutex> lk(mu_);
                        last_error_ = Status(Code::kIOError);
                    }
                    sync_thread_failed_.store(true, std::memory_order_release);
                    stop_sync_.store(true, std::memory_order_release);
                    sync_cv_.notify_all();
                }
                // 即使 SyncLoop 因异常退出，也必须执行收尾。
                // 否则后台线程失败后，预算模式写入在正常关闭时
                // 可能无法到达稳定存储。
                try { FinalSync(); }
                catch (...) {
                    std::lock_guard<std::mutex> lk(mu_);
                    last_error_ = Status(Code::kIOError);
                }
            });
    }

    Status WAL::StopAndSync() {
        if (sync_thread_.joinable()) {
            stop_sync_.store(true, std::memory_order_release);
            sync_cv_.notify_all();
            sync_thread_.join();
        }
        // 预算模式的工作线程在退出时执行最终同步；严格模式/无后台线程的 WAL
        // 没有这个退出钩子。FinalSync 幂等，因此两条路径共享同一契约。
        try {
            FinalSync();
        }
        catch (...) {
            std::lock_guard<std::mutex> guard(mu_);
            if (last_error_.ok()) last_error_ = Status(Code::kIOError);
        }
        // FinalSync 可能刚刚发布一个 descriptor。worker 必须保持运行直到
        // 本 generation 的 reserved/queued/in-flight 全部进入成功或失败终态。
        if (metadata_callbacks_.generation != 0 &&
            metadata_callbacks_.wait_generation_drained) {
            Status boundary_status;
            try {
                boundary_status = metadata_callbacks_.wait_generation_drained(
                    metadata_callbacks_.generation);
            }
            catch (...) { boundary_status = Status(Code::kIOError); }
            if (!boundary_status.ok()) {
                std::lock_guard<std::mutex> guard(mu_);
                if (last_error_.ok()) last_error_ = boundary_status;
            }
        }
        std::lock_guard<std::mutex> lk(mu_);
        return last_error_;
    }

    WAL::~WAL() {
        // 析构函数无法向上传播持久化错误。需要淘汰活跃 WAL 代际的调用方
        // 必须先调用 StopAndSync() 并检查其结果。
        try { (void)StopAndSync(); }
        catch (...) {}

        const bool old_in_hold =
            cas_hold_head_ != nullptr && cas_old_head_ == cas_hold_tail_;
        auto* node = cas_hold_head_;
        while (node != nullptr) {
            auto* next = node == cas_hold_tail_
                ? nullptr : node->next.load(std::memory_order_acquire);
            if (node->value.ref.fetch_sub(1, std::memory_order_acq_rel) == 1)
                RecycleCasNode(node);
            node = next;
        }
        cas_hold_head_ = nullptr;
        cas_hold_tail_ = nullptr;
        if (cas_old_head_ != nullptr && !old_in_hold) {
            if (cas_old_head_->value.ref.fetch_sub(1, std::memory_order_acq_rel) == 1)
                RecycleCasNode(cas_old_head_);
        }
        cas_old_head_ = nullptr;
        std::lock_guard<std::mutex> pool_lk(cas_pool_mu_);
        for (auto* pooled : cas_pool_) delete pooled;
        cas_pool_.clear();
    }

    WAL::CasQNode* WAL::AcquireCasNode() {
        {
            std::lock_guard<std::mutex> lk(cas_pool_mu_);
            if (!cas_pool_.empty()) {
                CasQNode* node = cas_pool_.back();
                cas_pool_.pop_back();
                if (collect_write_path_stats_)
                    cas_pool_hits_.fetch_add(1, std::memory_order_relaxed);
                return node;
            }
        }
        if (collect_write_path_stats_)
            cas_pool_misses_.fetch_add(1, std::memory_order_relaxed);
        return new CasQNode();
    }

    void WAL::RecycleCasNode(CasQNode* node) noexcept {
        if (!node) return;
        ScopedDurationRecorder recycle_timer(cas_node_recycle_duration_,
            collect_write_path_stats_);
        node->next.store(nullptr, std::memory_order_relaxed);
        node->value.seq = 0;
        node->value.sync = false;
        node->value.ok = false;
        node->value.wait_boundary = false;
        node->value.completion.reset();
        node->value.abandon = false;
        node->value.done.store(false, std::memory_order_relaxed);
        node->value.ref.store(1, std::memory_order_relaxed);
        if (node->value.record.capacity() > 64u * 1024u)
            std::string{}.swap(node->value.record);
        else
            node->value.record.clear();
        try {
            std::lock_guard<std::mutex> lk(cas_pool_mu_);
            if (cas_pool_.size() >= kCasNodePoolLimit) { delete node; return; }
            if (cas_pool_.capacity() < kCasNodePoolLimit) cas_pool_.reserve(kCasNodePoolLimit);
            cas_pool_.push_back(node);
        } catch (...) { delete node; }
    }

    // ============================================================================
    // 就地编码：直接把 v2 记录写进目标缓冲末尾。
    //
    // 与「payload string → record string → 批拼接 string」三段式相比，
    // 少了 2 次堆分配和 2 次全量 memcpy；产出的字节序列完全相同。
    // ============================================================================
    void WAL::EncodeRecord(std::string* buf, uint64_t sequence, RecordType type,
        const std::string& key, const std::string& value) {
        const size_t payload_size = kV2HeaderSize + key.size() + value.size();
        const size_t begin = buf->size();
        // 一次 resize 预留「外层头 8 字节 + payload」，先写 payload 再回填头。
        buf->resize(begin + 8 + payload_size);
        char* p = &(*buf)[begin + 8];

        p[0] = static_cast<char>(kWalV2Marker);
        p[1] = static_cast<char>(kWalV2Version);
        p[2] = static_cast<char>(type);
        for (unsigned i = 0; i < 8; ++i)
            p[3 + i] = static_cast<char>((sequence >> (8 * i)) & 0xFF);
        const uint32_t klen = static_cast<uint32_t>(key.size());
        const uint32_t vlen = static_cast<uint32_t>(value.size());
        for (unsigned i = 0; i < 4; ++i)
            p[11 + i] = static_cast<char>((klen >> (8 * i)) & 0xFF);
        for (unsigned i = 0; i < 4; ++i)
            p[15 + i] = static_cast<char>((vlen >> (8 * i)) & 0xFF);
        if (!key.empty()) std::memcpy(p + kV2HeaderSize, key.data(), key.size());
        if (!value.empty())
            std::memcpy(p + kV2HeaderSize + key.size(), value.data(), value.size());

        // CRC 只覆盖 payload（不含外层头）；len 置最高位标记 v2。
        const uint32_t crc = CRC32C::Compute(p, payload_size);
        const uint32_t length = static_cast<uint32_t>(payload_size) | kWalV2Flag;
        // 回填外层头。len/crc 本机字节序写入，与 legacy 及 Recover 读法一致。
        std::memcpy(&(*buf)[begin], &length, sizeof(length));
        std::memcpy(&(*buf)[begin + 4], &crc, sizeof(crc));
    }

    // 等到可以按票号把字节接进批缓冲。
    // 调用前必须持有 lk，返回时仍然持有。已经轮到自己则立即返回。
    // 前一条还在锁外编码时先放开锁 pause 自旋，避免小记录睡进 futex；
    // 自旋超过约数千次再睡，大记录编码不会空转占满核。
    void WAL::WaitAppendTurn(std::unique_lock<std::mutex>& lk, uint64_t my_ticket) {
        const bool waited = append_ticket_.load(std::memory_order_relaxed) != my_ticket;
        const auto wait_started = waited && collect_write_path_stats_
            ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        while (append_ticket_.load(std::memory_order_relaxed) != my_ticket) {
            lk.unlock();
            int spins = 0;
            while (append_ticket_.load(std::memory_order_acquire) != my_ticket &&
                spins < 4000) {
                ++spins;
                port::CpuRelax();
            }
            lk.lock();
            if (append_ticket_.load(std::memory_order_relaxed) == my_ticket) {
                // 自旋阶段直接取得票号也必须计入；不能只统计进入 cv 的等待者。
                if (waited && collect_write_path_stats_)
                    ticket_wait_ns_.fetch_add(NanosSince(wait_started),
                        std::memory_order_relaxed);
                return;
            }
            // ★ 标记 cv waiter：编码路径只在 cv_waiters_>0 时才 notify，
            //   避免每条记录都无条件 cv_.notify_all（8线程下 ~7 次无效唤醒/条）。
            cv_waiters_.fetch_add(1, std::memory_order_relaxed);
            cv_.wait(lk);
            cv_waiters_.fetch_sub(1, std::memory_order_relaxed);
        }
        if (waited && collect_write_path_stats_)
            ticket_wait_ns_.fetch_add(NanosSince(wait_started), std::memory_order_relaxed);
    }

    // 单条写入：直接委托 AppendInternal（与整批共用组提交协议）。
    Status WAL::Append(const std::string& key, const std::string& value,
        RecordType type, uint64_t* sequence, bool sync) {
        return AppendInternal(key, value, type, sequence, sync);
    }

    // CAS 写者准入与 Reset 共用 mu_/cv_。计数覆盖从预留前到 done/引用释放，
    // 因此 Reset 关闭准入后，计数归零即意味着没有生产者或 leader 再访问队列。
    bool WAL::TryEnterWriter(Status* error) {
        uint64_t state = writer_admission_state_.load(std::memory_order_acquire);
        for (;;) {
            if ((state & kWriterAdmissionClosed) != 0) {
                *error = Status::IOError("WAL generation writer admission is closed");
                return false;
            }
            if ((state & kWriterAdmissionCountMask) == kWriterAdmissionCountMask) {
                *error = Status(Code::kBusy, "WAL writer admission counter is exhausted");
                return false;
            }
            if (writer_admission_state_.compare_exchange_weak(
                state, state + 1, std::memory_order_acq_rel,
                std::memory_order_acquire))
                return true;
        }
    }

    void WAL::LeaveWriter() noexcept {
        const uint64_t previous =
            writer_admission_state_.fetch_sub(1, std::memory_order_acq_rel);
        if ((previous & kWriterAdmissionCountMask) == 1)
            cv_.notify_all();
    }

    bool WAL::BeginCasWrite(Status* error) {
        if (!TryEnterWriter(error)) return false;
        try {
            std::unique_lock<std::mutex> lk(mu_);
            if (stopped_) {
                *error = last_error_.ok()
                    ? Status::IOError("WAL generation has been stopped") : last_error_;
                lk.unlock();
                LeaveWriter();
                return false;
            }
            if (!last_error_.ok()) {
                *error = last_error_;
                lk.unlock();
                LeaveWriter();
                return false;
            }
            ++cas_writers_inflight_;
            return true;
        }
        catch (...) {
            LeaveWriter();
            *error = Status(Code::kIOError);
            return false;
        }
    }

    void WAL::EndCasWrite() {
        std::lock_guard<std::mutex> lk(mu_);
        if (cas_writers_inflight_ > 0) --cas_writers_inflight_;
        cv_.notify_all();
    }

    // ============================================================================
    // CAS leader 快速路径：入队预留原子取号（带序号 tail）→ 锁外编码 → 链接 →
    // CAS 竞争 leader 批量按入队序 append。入口通过原子 admission gate 登记，
    // 退出时先结束 leader/inflight 状态再释放准入计数；序号预留、编码、链接与 leader drain 不持组提交锁，也不
    // 经过 ticket 顺序等待，避免传统 leader/follower 的全局锁排队。
    // ============================================================================
    Status WAL::AppendCasLeader(const std::string& key, const std::string& value,
        RecordType type, uint64_t* sequence, bool sync) {
        Status admission;
        if (!BeginCasWrite(&admission)) return admission;
        WriterAdmissionGuard writer_admission(this);
        CasWriterGuard writer_guard{ this };
        // 带序号 tail：入队预留（CAS 循环替换 tail）原子返回入队序号，
        // seq 分配顺序 = 入队顺序，天然连续无空洞。先分配节点再预留，
        // 预留与编码之间若抛异常（编码分配失败），节点以 abandon 占位入队，
        // 推进水位不落字节，leader 不会在空洞上等死；同时置 sticky 错误
        // 冻结本代际（WAL-D1），空洞之后的写入不再被确认，交由重开恢复。
        MpscQueue<CasNode>::Node* node = nullptr;
        try {
            {
                ScopedDurationRecorder acquire_timer(cas_node_acquire_duration_,
                    collect_write_path_stats_);
                node = AcquireCasNode();
            }
        }
        catch (...) {
            // 尚未预留任何序列号，因此这是可重试的准入失败。
            return Status(Code::kIOError);
        }
        node->value.sync = sync;
        node->value.wait_boundary = sync || (sync_ && !budget_mode_);
        node->value.completion.reset();
        node->value.done.store(false, std::memory_order_relaxed);
        node->value.ok = false;
        MpscQueue<CasNode>::BatchTicket ticket;
        bool reserve_ok = false;
        uint64_t reserve_retries = 0;
        {
            ScopedDurationRecorder reserve_timer(cas_enqueue_reserve_duration_,
                collect_write_path_stats_);
            reserve_ok = cas_queue_.TryPushReserveBatch(node, 1, &ticket, &reserve_retries);
        }
        if (collect_write_path_stats_ && reserve_retries)
            cas_queue_reserve_retries_.fetch_add(reserve_retries, std::memory_order_relaxed);
        if (!reserve_ok) {
            RecycleCasNode(node);
            return Status::IOError("WAL sequence space exhausted");
        }
        const uint64_t seq = ticket.first;
        if (sequence) *sequence = seq;
        node->value.seq = seq;
        try {
            ScopedDurationRecorder encoding_timer(encoding_duration_, collect_write_path_stats_);
            EncodeRecord(&node->value.record, seq, type, key, value);
        }
        catch (...) {
            // 编码失败（如 OOM）时号段已被预留。若只置 abandon 占位而继续
            // 确认后续写入，WAL 字节流会留下序号空洞，崩溃后恢复在空洞处
            // 拒开整库（WAL-D1）。与非 CAS 路径 FailLegacyQueueLocked 对齐：
            // 立即置 sticky 错误冻结本代际，后续写入在准入处被拒，交由重开
            // 恢复；占位节点仍入队让 leader 推进水位，不会在空洞上等死。
            node->value.abandon = true;
            // sticky 必须用无消息的 Status：带字符串的 IOError 会再分配，
            // 二次 bad_alloc 会逃出本 catch，预留节点永远不 Link，DrainAll
            // 在「tail 已前进、next 仍为空」上无超时空转，写者占着 write_mu_ 挂死。
            std::lock_guard<std::mutex> lk(mu_);
            if (last_error_.ok())
                last_error_ = Status(Code::kIOError);
        }
        // 编码完成才链接（release 发布）：消费者读到节点时 record 必已完成。
        {
            ScopedDurationRecorder link_timer(cas_enqueue_link_duration_,
                collect_write_path_stats_);
            cas_queue_.Link(ticket.prev, node);
        }
        const auto completion_wait_started = collect_write_path_stats_
            ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        // 通知：唤醒「空洞等待」的 leader（DrainCas 空洞时在 cas_hole_cv_ 上阻塞）。
        // 不用组提交那把 cv_ 的 mu_：Reset 会持 mu_ 等 leader 退出，leader 再去
        // 抢 mu_ 睡觉就是死锁。notify 组提交 cv_ 只是顺带唤醒 Reset / follower。
        cv_.notify_all();
        cas_hole_cv_.notify_all();

        // CAS 竞争 leader：成功者自己批量刷盘（无跨线程调度）。
        bool expect = false;
        const bool became_leader = cas_leader_.compare_exchange_strong(expect, true,
            std::memory_order_acq_rel);
        if (!became_leader && collect_write_path_stats_)
            cas_leader_contention_.fetch_add(1, std::memory_order_relaxed);
        if (became_leader) {
            // 聚批窗口（tuning_.cas_batch_us>0 时）：拿权后微自旋等更多写者
            // 入队，批大 → 刷盘/交接次数少（云端批小 ~1.8 条时批固定开销主导）。
            // 自适应：按 ~1µs 片轮询队列序号，连续 ≈2µs 无新写者即提前带队
            // （停增即止，稀疏到达不白付全额窗口）。复查循环的 drain 不聚批。
            bool execute_cas_batch_wait = tuning_.cas_batch_us > 0;
            if (execute_cas_batch_wait && tuning_.cas_batch_adaptive) {
                // admission count 包含已准入但尚未链接入 MPSC 队列的 writer，
                // 能提前反映并发写者压力；读取是观测，不参与准入正确性。
                const uint64_t active_writers =
                    writer_admission_state_.load(std::memory_order_acquire) &
                    kWriterAdmissionCountMask;
                const uint32_t hardware_threads = cas_batch_hardware_threads_;
                const bool durable_request = sync || (sync_ && !budget_mode_);
                execute_cas_batch_wait = wal_internal::ShouldWaitForCasBatch(
                    true, durable_request, active_writers, hardware_threads);
                if (!execute_cas_batch_wait && collect_write_path_stats_)
                    cas_batch_adaptive_skips_.fetch_add(1, std::memory_order_relaxed);
            }
            if (execute_cas_batch_wait) {
                ScopedDurationRecorder cas_batch_wait_timer(
                    cas_batch_wait_duration_, collect_write_path_stats_);
                const auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::microseconds(tuning_.cas_batch_us);
                uint64_t last_seq = cas_queue_.Seq();
                int idle_slices = 0;
                while (std::chrono::steady_clock::now() < deadline) {
                    const uint64_t cur = cas_queue_.Seq();
                    if (cur == last_seq) {
                        if (++idle_slices >= 2) break;   // 到达流停了 → 刷
                    } else {
                        last_seq = cur;
                        idle_slices = 0;
                    }
                    // ~1µs 片：pause 自旋到片边界（与 C1 聚批同款写法，时间语义
                    // 准确；不用 volatile 计数——C++20 弃用 volatile ++）。
                    const auto slice_end = std::chrono::steady_clock::now() +
                        std::chrono::microseconds(1);
                    while (std::chrono::steady_clock::now() < slice_end) port::CpuRelax();
                }
            }
            // 只负责本轮 drain，随后释放 leader。不能在仍持有 leader 时
            // 先检查队列为空再清标志：生产者可能在检查后入队、看到 leader=true
            // 而放弃接管，随后旧 leader 清标志退出，造成永久无人 drain。
            // 等待者在 done 轮询中会尝试接管（TryHelpCasLeader），关闭该窗口。
            DrainCasGuarded();
            cas_leader_.store(false, std::memory_order_release);
        }

        // 等 done（短自旋 + 长等待 yield，避免饿死）。分别统计忙等与让出 CPU 的次数，
        // 这两者是不同的 CPU 消耗来源；completion_wait 仍覆盖二者与 leader I/O。
        uint64_t poll_iterations = 0;
        uint64_t spin_iterations = 0;
        uint64_t yields = 0;
        while (!node->value.done.load(std::memory_order_acquire)) {
            ++poll_iterations;
            if (wal_internal::ShouldCpuRelaxForCasCompletion(
                poll_iterations, tuning_.cas_completion_spin_iterations)) {
                port::CpuRelax();
                ++spin_iterations;
            } else {
                ++yields;
                TryHelpCasLeader();
                std::this_thread::yield();
            }
        }
        if (collect_write_path_stats_) {
            // 只统计实际执行 CpuRelax 的轮次；yield 轮次单独计数。
            cas_completion_spin_iterations_.fetch_add(
                spin_iterations, std::memory_order_relaxed);
            cas_completion_yields_.fetch_add(yields, std::memory_order_relaxed);
        }
        const bool ok = node->value.ok;
        const bool wait_boundary = node->value.wait_boundary;
        const auto boundary_completion = node->value.completion;
        if (collect_write_path_stats_)
            cas_completion_wait_ns_.fetch_add(
                NanosSince(completion_wait_started), std::memory_order_relaxed);
        if (node->value.ref.fetch_sub(1, std::memory_order_acq_rel) == 1)
            RecycleCasNode(node);
        if (ok) return WaitCasBoundary(boundary_completion, wait_boundary);
        // last_error_ 由 leader 在 mu_ 下写，这里必须加锁读，否则数据竞争。
        Status err;
        {
            std::lock_guard<std::mutex> lk(mu_);
            err = last_error_;
        }
        return err.ok() ? Status::IOError("WAL append failed") : err;
    }

    // 等待中的写者协助接管 leader。生产者入队后若看到旧 leader 仍持有
    // 标志，会在 done 等待循环中重新检查；旧 leader 释放后，等待者可接管。
    // 仅在成功取得 leader 后访问消费者私有的 cas_hold_* / MPSC head_。
    void WAL::TryHelpCasLeader() noexcept {
        if (cas_leader_.load(std::memory_order_acquire)) return;
        bool expected = false;
        if (!cas_leader_.compare_exchange_strong(expected, true,
            std::memory_order_acq_rel, std::memory_order_acquire))
            return;
        DrainCasGuarded();
        cas_leader_.store(false, std::memory_order_release);
    }

    // WR-D4：DrainCas 的异常守卫。任何逃逸异常（如缓冲扩容 OOM）都必须
    // 完成在途节点并释放 leader 标志，否则 cas_leader_ 永置 true、其余写者
    // 在 done 上无限自旋。异常批次记为失败并置 sticky，交由重开恢复。
    void WAL::DrainCasGuarded() noexcept {
        try {
            DrainCas();
        }
        catch (...) {
            {
                std::lock_guard<std::mutex> lk(mu_);
                if (last_error_.ok())
                    last_error_ = Status::IOError("WAL CAS drain failed");
            }
            auto* completed = cas_hold_head_;
            while (completed != nullptr) {
                auto* next = completed == cas_hold_tail_
                    ? nullptr : completed->next.load(std::memory_order_acquire);
                completed->value.ok = false;
                completed->value.done.store(true, std::memory_order_release);
                if (completed != cas_old_head_) {
                    if (completed->value.ref.fetch_sub(1, std::memory_order_acq_rel) == 1)
                        RecycleCasNode(completed);
                }
                completed = next;
            }
            cas_hold_head_ = nullptr;
            cas_hold_tail_ = nullptr;
        }
    }

    void WAL::DrainCas() {
        constexpr size_t kSeg = 65536;
        std::string& buf = cas_io_buf_;

        for (;;) {
            std::pair<MpscQueue<CasNode>::Node*, MpscQueue<CasNode>::Node*> drained;
            {
                ScopedDurationRecorder drain_timer(cas_queue_drain_duration_,
                    collect_write_path_stats_);
                drained = cas_queue_.DrainAll();
            }
            auto [first, last] = drained;
            if (first != nullptr) {
                if (cas_old_head_ != nullptr && cas_hold_head_ == nullptr) {
                    if (cas_old_head_->value.ref.fetch_sub(1, std::memory_order_acq_rel) == 1)
                        RecycleCasNode(cas_old_head_);
                }
                if (cas_hold_head_ == nullptr) cas_hold_head_ = first;
                for (auto* node = first; ; ) {
                    node->value.ref.fetch_add(1, std::memory_order_relaxed);
                    if (node == last) break;
                    node = node->next.load(std::memory_order_acquire);
                }
                cas_hold_tail_ = last;
                cas_old_head_ = last;
            }

            const uint64_t start = cas_flushed_seq_.load(std::memory_order_acquire) + 1;
            size_t n = 0;
            uint64_t last_record_sequence = 0;
            bool full = false;
            buf.clear();
            const std::string* direct_record = nullptr;
            auto* node = cas_hold_head_;
            {
                ScopedDurationRecorder assemble_timer(cas_batch_assemble_duration_,
                    collect_write_path_stats_);
                while (node != nullptr) {
                if (node->value.seq < start) break;
                if (node->value.seq != start + n) break;
                if (!node->value.abandon) {
                    last_record_sequence = node->value.seq;
                    const size_t record_size = node->value.record.size();
                    if (buf.empty() && n == 0 && record_size > kSeg) {
                        direct_record = &node->value.record;
                        ++n;
                        // 原拼接路径会把超大记录后紧邻的 abandon 占位也纳入
                        // 同一批（它们不增加字节，但参与 sync 与批次计数）。
                        // 只有 hold 链中确有下一条数据记录时才标记 full；若链尾
                        // 仍可能有在途 producer，保留原来的 sync 聚批等待行为。
                        auto* tail = node;
                        while (tail != cas_hold_tail_) {
                            auto* next = tail->next.load(std::memory_order_acquire);
                            if (next->value.seq != start + n) break;
                            if (!next->value.abandon) {
                                full = true;
                                break;
                            }
                            ++n;
                            tail = next;
                        }
                        break;
                    }
                    if (buf.size() + record_size > kSeg && n > 0) {
                        full = true;
                        break;
                    }
                    buf.append(node->value.record);
                }
                ++n;
                if (node == cas_hold_tail_) break;
                node = node->next.load(std::memory_order_acquire);
                }
            }

            if (n == 0) {
                const uint64_t flushed = cas_flushed_seq_.load(std::memory_order_acquire);
                while (cas_hold_head_ != nullptr &&
                    cas_hold_head_->value.seq <= flushed) {
                    auto* stale = cas_hold_head_;
                    auto* next = stale == cas_hold_tail_
                        ? nullptr : stale->next.load(std::memory_order_acquire);
                    stale->value.ok = false;
                    stale->value.done.store(true, std::memory_order_release);
                    if (stale != cas_old_head_) {
                        if (stale->value.ref.fetch_sub(1, std::memory_order_acq_rel) == 1)
                            RecycleCasNode(stale);
                    }
                    cas_hold_head_ = next;
                    if (next == nullptr) cas_hold_tail_ = nullptr;
                }
                if (cas_hold_head_ == nullptr && cas_queue_.IsEmpty()) return;
                {
                    ScopedDurationRecorder hole_wait_timer(cas_hole_wait_duration_,
                        collect_write_path_stats_);
                    std::unique_lock<std::mutex> lk(cas_hole_mu_);
                    const auto wait_status = cas_hole_cv_.wait_for(lk, std::chrono::milliseconds(2));
                    if (collect_write_path_stats_) {
                        if (wait_status == std::cv_status::timeout)
                            cas_hole_wait_timeouts_.fetch_add(1, std::memory_order_relaxed);
                        else
                            cas_hole_wait_wakeups_.fetch_add(1, std::memory_order_relaxed);
                    }
                }
                continue;
            }

            bool need_sync = false;
            auto* sync_node = cas_hold_head_;
            for (size_t i = 0; i < n; ++i) {
                if (sync_node->value.sync) need_sync = true;
                if (i + 1 < n)
                    sync_node = sync_node->next.load(std::memory_order_acquire);
            }
            if ((sync_ || need_sync) && !full && !cas_queue_.IsEmpty())
                continue;

            const bool must_sync = need_sync || (sync_ && !budget_mode_);
            WalBoundaryQueue::Reservation boundary_reservation;
            std::shared_ptr<WalGroupCompletion> boundary_completion;
            Status st;
            bool append_attempted = false;
            bool queued_boundary = false;
            bool did_sync = false;
            uint32_t synced_segment = 0;
            uint64_t synced_size = 0;
            uint64_t synced_sequence = 0;
            const Slice write_slice = direct_record
                ? Slice(*direct_record) : Slice(buf);
            const size_t write_size = write_slice.size();

            // I/O 失败一旦成为粘性错误，绝不能再追加后续序列号区间：
            // 失败或部分写入可能留下恢复时可截断的残缺尾部，
            // 但若在其后继续追加记录，就会把这种尾部损坏
            // 变成文件内部损坏。
            bool sticky_error = false;
            {
                std::lock_guard<std::mutex> lk(mu_);
                sticky_error = !last_error_.ok();
            }
            if (sticky_error) {
                st = Status(Code::kIOError);
            } else if (write_size != 0 && must_sync && metadata_callbacks_.reserve_boundary) {
                st = ReserveDurableBoundary(&boundary_reservation);
                if (st.ok()) boundary_completion = boundary_reservation.completion();
            }
            if (st.ok() && !sticky_error && write_size != 0) {
                try {
                    std::unique_lock<std::mutex> io(io_mu_, std::defer_lock);
                    {
                        ScopedDurationRecorder io_wait_timer(io_mutex_wait_duration_,
                            collect_write_path_stats_);
                        io.lock();
                    }
                    if (!file_) {
                        st = Status(Code::kIOError);
                    } else {
                        if (collect_write_path_stats_)
                            append_io_calls_.fetch_add(1, std::memory_order_relaxed);
                        const auto a0 = collect_write_path_stats_
                            ? std::chrono::steady_clock::now()
                            : std::chrono::steady_clock::time_point{};
                        append_attempted = true;
                        st = file_->Append(write_slice);
                        // Append I/O 只包含 Append 调用；Sync 在下方独立计入 sync_ns，
                        // 不把同一段设备同步延迟重复记入两个阶段。
                        if (collect_write_path_stats_)
                            append_io_ns_.fetch_add(NanosSince(a0), std::memory_order_relaxed);
                        if (st.ok()) {
                            if (last_record_sequence == 0) {
                                st = Status::Corruption("WAL CAS batch has bytes but no record sequence");
                            } else {
                                active_segment_last_sequence_ = last_record_sequence;
                            }
                        }
                        if (st.ok()) {
                            if (need_sync || (sync_ && !budget_mode_)) {
                                if (collect_write_path_stats_)
                                    sync_calls_.fetch_add(1, std::memory_order_relaxed);
                                const auto s0 = collect_write_path_stats_
                                    ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
                                {
                                    std::lock_guard<std::mutex> sync_order(durable_sync_order_mu_);
                                    st = file_->Sync();
                                    if (st.ok()) {
                                        did_sync = true;
                                        synced_segment = segment_index_;
                                        synced_size = file_->Size();
                                        synced_sequence = active_segment_last_sequence_;
                                        if (boundary_reservation) {
                                            PublishDurableBoundaryLocked(&boundary_reservation,
                                                synced_segment, synced_size, synced_sequence);
                                            queued_boundary = true;
                                        }
                                    }
                                }
                                if (collect_write_path_stats_)
                                    sync_ns_.fetch_add(NanosSince(s0), std::memory_order_relaxed);
                                if (st.ok() && budget_mode_)
                                    unsynced_bytes_.store(0, std::memory_order_relaxed);
                            } else if (budget_mode_) {
                                // CAS leader 必须遵守与 FlushBatch 相同的预算模式约定：
                                // Append 只能把数据拷入 BufferedWritableFile 的用户态缓冲。
                                // 一次成功的 Put 必须在确认前将这些字节排空到操作系统；
                                // 后续的 fsync（掉电持久性）由后台线程负责，
                                // 而不是这次用户态排空。
                                if (collect_write_path_stats_)
                                    flush_to_os_calls_.fetch_add(1, std::memory_order_relaxed);
                                const auto flush_started = collect_write_path_stats_
                                    ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
                                st = file_->Flush();
                                if (collect_write_path_stats_)
                                    flush_to_os_ns_.fetch_add(NanosSince(flush_started),
                                        std::memory_order_relaxed);
                                if (st.ok()) {
                                    unsynced_bytes_.fetch_add(write_size, std::memory_order_relaxed);
                                    sync_cv_.notify_one();
                                }
                            }
                        }
                        if (st.ok()) bytes_.fetch_add(write_size, std::memory_order_relaxed);
                    }
                } catch (...) {
                    // WritableFile 的规范要求以 Status 报告错误，但适配器可能抛出异常
                    // （包括在内存压力下构造错误 Status 时）。需将其转换为
                    // 不分配内存的粘性错误，
                    // 使 leader 仍能完成所有排队节点。
                    st = Status(Code::kIOError);
                }
            }

            if (boundary_reservation) {
                if (append_attempted && !queued_boundary)
                    boundary_reservation.FailUncertain(st.ok() ? Status(Code::kIOError) : st);
                else if (!queued_boundary)
                    boundary_reservation.Cancel(st.ok() ? Status(Code::kIOError) : st);
            }
            if (st.ok() && did_sync && !queued_boundary)
                st = CommitDurableBoundary(synced_segment, synced_size, synced_sequence);

            if (boundary_completion) {
                auto* completion_node = cas_hold_head_;
                for (size_t i = 0; i < n && completion_node != nullptr; ++i) {
                    completion_node->value.completion = boundary_completion;
                    completion_node = completion_node == cas_hold_tail_ ? nullptr
                        : completion_node->next.load(std::memory_order_acquire);
                }
            }

            if (collect_write_path_stats_) {
                batches_.fetch_add(1, std::memory_order_relaxed);
                records_.fetch_add(n, std::memory_order_relaxed);
                const size_t hi = n >= 8 ? 8 : n;
                batch_size_hist_[hi].fetch_add(1, std::memory_order_relaxed);
            }

            const uint64_t end = start + n - 1;
            cas_flushed_seq_.store(end, std::memory_order_release);
            const bool batch_ok = st.ok();
            if (!batch_ok) {
                std::lock_guard<std::mutex> lk(mu_);
                if (last_error_.ok()) last_error_ = std::move(st);
            }

            auto* completed = cas_hold_head_;
            for (size_t i = 0; i < n; ++i) {
                auto* next = completed == cas_hold_tail_
                    ? nullptr : completed->next.load(std::memory_order_acquire);
                completed->value.ok = batch_ok && !completed->value.abandon;
                completed->value.done.store(true, std::memory_order_release);
                if (completed != cas_old_head_) {
                    if (completed->value.ref.fetch_sub(1, std::memory_order_acq_rel) == 1)
                        RecycleCasNode(completed);
                }
                completed = next;
            }
            cas_hold_head_ = completed;
            if (completed == nullptr) cas_hold_tail_ = nullptr;
            return;
        }
    }

    // 整批写入：一次入队、一个票号、一次 I/O。批内序列号连续递增。
    // 流程：尺寸校验 → 持锁入队领票号 → 组提交主循环（leader 刷盘 /
    // follower 等票号），与 AppendInternal 的循环结构完全一致。
    Status WAL::AppendBatch(const std::vector<WriteBatch::Entry>& entries,
        uint64_t* first_sequence, bool sync) {
        if (first_sequence) *first_sequence = 0;
        if (entries.empty()) return Status::OK();

        // 逐条校验尺寸，任一条超限则整批拒绝，不写入任何字节。
        for (const auto& e : entries) {
            if (e.key.size() > (std::numeric_limits<uint32_t>::max)() ||
                e.value.size() > (std::numeric_limits<uint32_t>::max)())
                return Status::InvalidArgument("WAL key/value is too large");
            if (kV2HeaderSize + e.key.size() + e.value.size() >= kWalV2Flag)
                return Status::InvalidArgument("WAL record is too large");
        }

        // CAS leader：整批一次入队（seq 连续分配），写者等整批 done 后返回。
        if (tuning_.cas_leader) {
            Status admission;
            if (!BeginCasWrite(&admission)) return admission;
            WriterAdmissionGuard writer_admission(this);
            CasWriterGuard writer_guard{ this };
            using QNode = MpscQueue<CasNode>::Node;
            // 节点在入队预留之前分配完。中途 new 失败不能留下已经预留的序号空洞。
            std::vector<QNode*> nodes;
            // 一次逻辑 AppendBatch 可能跨越多个物理 CAS group；预分配 token
            // 收集区，等所有 node 引用释放后再逐个等待，避免 MANIFEST 延迟占住节点池。
            std::vector<std::shared_ptr<WalGroupCompletion>> boundary_completions;
            try {
                ScopedDurationRecorder acquire_timer(cas_node_acquire_duration_,
                    collect_write_path_stats_);
                nodes.reserve(entries.size());
                for (size_t i = 0; i < entries.size(); ++i)
                    nodes.push_back(AcquireCasNode());
                // 在全部 QNode 创建后、序号预留前分配 token 收集区。
                // 这样保留既有“部分对齐节点创建后分配失败”的故障语义，
                // 同时任何额外分配失败仍发生在 CAS sequence reserve 之前。
                boundary_completions.reserve(entries.size());
            }
            catch (...) {
                for (auto* n : nodes) RecycleCasNode(n);
                return Status(Code::kIOError);
            }
            // 带序号 tail：整批一次入队预留（CAS 原子占用 [first, first+n)），
            // 批内 seq 连续、不被其他写者穿插，天然无空洞。
            MpscQueue<CasNode>::BatchTicket bt;
            uint64_t reserve_retries = 0;
            bool reserve_ok = false;
            {
                ScopedDurationRecorder reserve_timer(cas_enqueue_reserve_duration_,
                    collect_write_path_stats_);
                reserve_ok = cas_queue_.TryPushReserveBatch(
                    nodes.back(), entries.size(), &bt, &reserve_retries);
            }
            if (collect_write_path_stats_ && reserve_retries)
                cas_queue_reserve_retries_.fetch_add(reserve_retries, std::memory_order_relaxed);
            if (!reserve_ok) {
                for (auto* n : nodes) RecycleCasNode(n);
                return Status::IOError("WAL sequence space exhausted");
            }
            const uint64_t first = bt.first;
            if (first_sequence) *first_sequence = first;
            for (size_t i = 0; i < entries.size(); ++i) {
                nodes[i]->value.seq = first + i;
                nodes[i]->value.sync = sync;
                nodes[i]->value.wait_boundary = sync || (sync_ && !budget_mode_);
                nodes[i]->value.completion.reset();
                nodes[i]->value.done.store(false, std::memory_order_relaxed);
                nodes[i]->value.ok = false;
            }
            bool encode_failed = false;
            {
            ScopedDurationRecorder encoding_timer(encoding_duration_, collect_write_path_stats_);
            for (size_t i = 0; i < entries.size(); ++i) {
                auto* node = nodes[i];
                if (!encode_failed) {
                    try {
                        EncodeRecord(&node->value.record, first + i, entries[i].type,
                            entries[i].key, entries[i].value);
                    }
                    catch (...) {
                        encode_failed = true;
                        node->value.abandon = true;
                    }
                }
                else {
                    node->value.abandon = true;
                }
            }
            }
            if (encode_failed) {
                // 与单条 CAS 路径同理（WAL-D1）：号段已预留而编码失败，
                // 必须冻结本代际，禁止后续写入在空洞之后被确认。
                // 无消息 Status，避免二次分配抛出后跳过下面的 Link。
                std::lock_guard<std::mutex> lk(mu_);
                if (last_error_.ok())
                    last_error_ = Status(Code::kIOError);
            }
            // 编码完成才链接（release 发布）：消费者读到节点时 record 必已完成。
            // 批首链接到前驱，批内按序链接。
            {
                ScopedDurationRecorder link_timer(cas_enqueue_link_duration_,
                    collect_write_path_stats_);
                cas_queue_.Link(bt.prev, nodes[0]);
                for (size_t i = 1; i < entries.size(); ++i)
                    cas_queue_.Link(nodes[i - 1], nodes[i]);
            }
            const auto completion_wait_started = collect_write_path_stats_
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            // 整批也要叫醒等空洞的 leader。只靠 2ms 超时会把大批量写拖成 stutter。
            cv_.notify_all();
            cas_hole_cv_.notify_all();

            bool expect = false;
            const bool became_leader = cas_leader_.compare_exchange_strong(expect, true,
                std::memory_order_acq_rel);
            if (!became_leader && collect_write_path_stats_)
                cas_leader_contention_.fetch_add(1, std::memory_order_relaxed);
            if (became_leader) {
                // 与单条 Append 使用同一交接规则：完成一次 drain 后立即
                // 释放 leader；等待中的任一写者可在观察到空闲时接管剩余队列。
                DrainCasGuarded();
                cas_leader_.store(false, std::memory_order_release);
            }

            bool any_bad = false;
            uint64_t completion_spin_iterations = 0;
            uint64_t completion_yields = 0;
            for (auto* n : nodes) {
                uint64_t poll_iterations = 0;
                uint64_t spin_iterations = 0;
                uint64_t yields = 0;
                while (!n->value.done.load(std::memory_order_acquire)) {
                    ++poll_iterations;
                    if (wal_internal::ShouldCpuRelaxForCasCompletion(
                        poll_iterations, tuning_.cas_completion_spin_iterations)) {
                        port::CpuRelax();
                        ++spin_iterations;
                    } else {
                        ++yields;
                        TryHelpCasLeader();
                        std::this_thread::yield();
                    }
                }
                completion_spin_iterations += spin_iterations;
                completion_yields += yields;
                if (!n->value.ok) any_bad = true;
                if (n->value.wait_boundary && n->value.completion &&
                    (boundary_completions.empty() ||
                        boundary_completions.back() != n->value.completion))
                    boundary_completions.push_back(n->value.completion);
                if (n->value.ref.fetch_sub(1, std::memory_order_acq_rel) == 1)
                    RecycleCasNode(n);
            }
            if (collect_write_path_stats_) {
                cas_completion_wait_ns_.fetch_add(
                    NanosSince(completion_wait_started), std::memory_order_relaxed);
                cas_completion_spin_iterations_.fetch_add(completion_spin_iterations, std::memory_order_relaxed);
                cas_completion_yields_.fetch_add(completion_yields, std::memory_order_relaxed);
            }
            if (!any_bad) {
                // nodes 与其 consumer 引用已全部回收，metadata 等待不会占用 CAS pool。
                for (const auto& completion : boundary_completions) {
                    const Status boundary_status = WaitCasBoundary(completion, true);
                    if (!boundary_status.ok()) return boundary_status;
                }
                return Status::OK();
            }
            Status err;
            {
                std::lock_guard<std::mutex> lk(mu_);
                err = last_error_;
            }
            return err.ok() ? Status::IOError("WAL append failed") : err;
        }

        Status admission_error;
        if (!TryEnterWriter(&admission_error)) return admission_error;
        WriterAdmissionGuard writer_admission(this);
        LegacyTicketWaiter boundary_waiter;
        boundary_waiter.wait_boundary = sync || (sync_ && !budget_mode_);
        const auto lock_started = collect_write_path_stats_
            ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        std::unique_lock lk(mu_);
        auto finish_legacy_success = [&]() -> Status {
            lk.unlock();
            return WaitLegacyBoundary(boundary_waiter);
        };
        if (stopped_)
            return last_error_.ok()
                ? Status::IOError("WAL generation has been stopped") : last_error_;
        if (collect_write_path_stats_)
            mutex_wait_ns_.fetch_add(NanosSince(lock_started), std::memory_order_relaxed);
        if (!file_) return open_status_.ok() ? Status::IOError("WAL not open") : open_status_;
        if (!last_error_.ok()) return last_error_;

        const uint64_t first = next_sequence_.load(std::memory_order_relaxed);
        constexpr uint64_t kMaxSequence = kMaxAssignableSequenceNumber;
        if (first == 0 || first > kMaxSequence ||
            static_cast<uint64_t>(entries.size()) > kMaxSequence - first + 1)
            return Status::IOError("WAL sequence space exhausted");
        next_sequence_.store(first + static_cast<uint64_t>(entries.size()),
            std::memory_order_relaxed);
        if (first_sequence) *first_sequence = first;
        const uint64_t my_ticket = next_ticket_++;
        // 按批 sync：本批要求强制 fsync 则 OR 进待刷盘标志（mu_ 内，线程安全）。
        pending_sync_ |= sync;

        // 就地编码：CRC/字节拼装在锁外完成——kParallelEncodeBytes=0 让所有
        // 记录走锁外路径（8线程下 wal_mutex_wait=112%/wal_queue_wait=282%，
        // 锁内编码是瓶颈），锁里只按票号把字节接进 active_buf_（短临界区）。
        // 磁盘字节与全部在锁内编码逐字节相同。阈值调回 >0 时锁内分支恢复生效。
        constexpr size_t kParallelEncodeBytes = 0;
        size_t batch_bytes = 0;
        for (const auto& e : entries)
            batch_bytes += kV2HeaderSize + e.key.size() + e.value.size();
        if (tuning_.direct_encode && batch_bytes >= kParallelEncodeBytes) {
            Status encode_error(Code::kIOError);
            std::string* combined = nullptr;
            lk.unlock();
            try {
                ScopedDurationRecorder encoding_timer(encoding_duration_, collect_write_path_stats_);
                std::string& encoded = WalEncodeBuf();
                uint64_t seq = first;
                for (const auto& e : entries)
                    EncodeRecord(&encoded, seq++, e.type, e.key, e.value);
                combined = &encoded;
            } catch (...) {
                lk.lock();
                WaitAppendTurn(lk, my_ticket);
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            }
            lk.lock();
            WaitAppendTurn(lk, my_ticket);
            if (!last_error_.ok())
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            try {
                active_waiters_.push_back(&boundary_waiter);
                active_buf_.append(*combined);
                active_buffer_last_sequence_ = first + static_cast<uint64_t>(entries.size()) - 1;
            } catch (...) {
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            }
            pending_records_ += entries.size();
            append_ticket_.store(my_ticket + 1, std::memory_order_release);
            NotifyCvIfWaiters();
        }
        else if (tuning_.direct_encode) {
            Status encode_error(Code::kIOError);
            WaitAppendTurn(lk, my_ticket);
            if (!last_error_.ok())
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            try {
                ScopedDurationRecorder encoding_timer(encoding_duration_, collect_write_path_stats_);
                uint64_t seq = first;
                for (const auto& e : entries)
                    EncodeRecord(&active_buf_, seq++, e.type, e.key, e.value);
                active_waiters_.push_back(&boundary_waiter);
                active_buffer_last_sequence_ = first + static_cast<uint64_t>(entries.size()) - 1;
            } catch (...) {
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            }
            pending_records_ += entries.size();
            append_ticket_.store(my_ticket + 1, std::memory_order_release);
            NotifyCvIfWaiters();
        }
        else {
            // legacy 编码路径：逐条编码再拼接成 combined，输出字节与就地路径相同。
            Status encode_error(Code::kIOError);
            try {
                ScopedDurationRecorder encoding_timer(encoding_duration_, collect_write_path_stats_);
                std::string combined;
                uint64_t seq = first;
                size_t total = 0;
                for (const auto& e : entries)
                    total += 8 + kV2HeaderSize + e.key.size() + e.value.size();
                combined.reserve(total);
                for (const auto& e : entries) {
                    std::string payload;
                    payload.reserve(kV2HeaderSize + e.key.size() + e.value.size());
                    payload.push_back(static_cast<char>(kWalV2Marker));
                    payload.push_back(static_cast<char>(kWalV2Version));
                    payload.push_back(static_cast<char>(e.type));
                    PutU64LE(&payload, seq++);
                    PutU32LE(&payload, static_cast<uint32_t>(e.key.size()));
                    PutU32LE(&payload, static_cast<uint32_t>(e.value.size()));
                    payload.append(e.key);
                    payload.append(e.value);
                    const uint32_t crc = CRC32C::Compute(payload.data(), payload.size());
                    const uint32_t length =
                        static_cast<uint32_t>(payload.size()) | kWalV2Flag;
                    combined.append(reinterpret_cast<const char*>(&length), sizeof(length));
                    combined.append(reinterpret_cast<const char*>(&crc), sizeof(crc));
                    combined.append(payload);
                }
                pending_.push_back({ std::move(combined), my_ticket,
                    first + static_cast<uint64_t>(entries.size()) - 1, &boundary_waiter });
            } catch (...) {
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            }
            pending_records_ += entries.size();
            // legacy 在同一临界区里领票并入队，没有锁外窗口。
            append_ticket_.store(next_ticket_, std::memory_order_release);
        }

        // 与单条 Append 共用同一套 leader/follower 协议。
        // cv 路径下 PublishProgress 必 cv_.notify_all()，被唤醒的跟随者回到
        // 循环顶重新竞争 leader 位带走新记录——票号发布即可安全返回。
        // 若强制排空会让单个 leader 串行独揽刷盘，剥夺跟随者接手机会，
        // 批聚合崩溃、写吞吐显著下降（实测 ~15%）。
        MaybeGather(lk, my_ticket);
        while (true) {
            const bool queue_nonempty = tuning_.direct_encode
                ? !active_buf_.empty() : !pending_.empty();
            // 循环顶出口：队列已空则按票号判定返回（cv 路径）。
            if (!queue_nonempty) {
                if (my_ticket < flushed_ticket_) return finish_legacy_success();
                if (my_ticket < failed_ticket_)  return last_error_;
            }

            // 无 leader：自己接任，取走当前整批去刷盘。
            if (!leader_active_ && !gathering_) {
                if (!tuning_.direct_encode && pending_.empty()) {
                    cv_.notify_all();
                    return Status::IOError("WAL group commit queue is unexpectedly empty");
                }
                leader_active_ = true;
                const size_t record_count = pending_records_;
                pending_records_ = 0;
                // 捕获本批 sync 要求并清零：I/O 期间新入队的 sync 归下一批。
                const bool batch_sync = pending_sync_;
                pending_sync_ = false;
                std::string direct;
                std::vector<LegacyTicketWaiter*> direct_waiters;
                uint64_t batch_end;
                uint64_t batch_last_sequence = 0;
                if (tuning_.direct_encode) {
                    direct.swap(active_buf_);
                    active_waiters_.swap(direct_waiters);
                    batch_last_sequence = active_buffer_last_sequence_;
                    active_buffer_last_sequence_ = 0;
                    // 只发布已经接进缓冲的票号。锁外还在编码的写者票号更高，
                    // 不能算进这批，否则他们的字节还没进 WAL 票号就被发布。
                    batch_end = append_ticket_.load(std::memory_order_relaxed);
                }
                else {
                    batch_scratch_.swap(pending_);
                    batch_end = batch_scratch_.back().ticket + 1;
                    batch_last_sequence = batch_scratch_.back().last_sequence;
                }
                if (collect_write_path_stats_) {
                    batches_.fetch_add(1, std::memory_order_relaxed);
                    records_.fetch_add(record_count, std::memory_order_relaxed);
                    // 批次大小直方图：跟踪组提交聚合度（1..7 精确，>=8 归入 8）。
                    const size_t hi = record_count >= 8 ? 8 : record_count;
                    batch_size_hist_[hi].fetch_add(1, std::memory_order_relaxed);
                }

                lk.unlock();
                Status st;
                try {
                    st = FlushBatch(batch_scratch_,
                        tuning_.direct_encode ? &direct : nullptr, batch_sync,
                        batch_last_sequence,
                        tuning_.direct_encode ? &direct_waiters : nullptr);
                } catch (...) {
                    // 抛异常的 WritableFile 适配器或批缓冲分配失败
                    // 不得让 leader_active_ 或等待该票号的跟随者卡住。
                    st = Status(Code::kIOError);
                }
                if (tuning_.direct_encode) {
                    lk.lock();
                    // ★ I/O 期间 follower 可能已把新记录编码进 active_buf_。
                    // 绝不能无条件 swap-back：那会把新记录换进局部 direct 并
                    // 随迭代析构丢弃，对应票号永不发布 → 永久挂死。
                    // 仅当没有新记录时才归还大容量缓冲。
                    if (active_buf_.empty()) {
                        direct.clear();
                        active_buf_.swap(direct);   // 归还容量
                    }
                    // 非空：新记录原样留在 active_buf_，由下一批带走；
                    // direct（旧批字节）在此析构释放。
                }
                else {
                    batch_scratch_.clear();
                    lk.lock();
                }

                leader_active_ = false;
                if (st.ok()) {
                    if (batch_end > flushed_ticket_) flushed_ticket_ = batch_end;
                }
                else {
                    FailLegacyQueueLocked(&st);
                }
                PublishProgress();

                // ★ 连续 leader 优化（cv 路径）: leader 完成 I/O 后如果队列
                // 非空且自己票号已 flush，继续带队刷下一批而非立即返回。
                // 原逻辑: leader 完成后立即返回，follower 被 notify 唤醒后
                //   经历 OS 调度延迟(~1-10µs) + 重新竞争锁 + 接手 leader 位，
                //   导致 queue 等待 ~11µs（占写路径 44%）。
                // 改后: leader 连续带队，follower 在 leader 做 I/O 期间入队后
                //   保持 cv_.wait 睡眠，票号被 leader 的 PublishProgress 发布后
                //   醒来发现已 flush 直接返回（循环顶出口），无唤醒→竞争开销。
                //   饿死安全: leader 票号已 flush 后 continue 回到循环顶，
                //   如果队列空则循环顶直接返回，新写者自然接手。
                const bool drained = tuning_.direct_encode
                    ? active_buf_.empty() : pending_.empty();
                if (drained) {
                    if (my_ticket < flushed_ticket_) { return finish_legacy_success(); }
                    if (my_ticket < failed_ticket_)  return last_error_;
                }
                // cv 路径: 票号已 flush 即返回（让新 leader 接手），
                //          否则继续带队（连续 leader 优化）
                if (my_ticket < flushed_ticket_) { return finish_legacy_success(); }
                if (my_ticket < failed_ticket_)  return last_error_;
                // 票号未 flush: 队列非空时继续带队，跳过 follower 唤醒延迟
                continue;
            }

            // follower（cv 路径）：持锁睡在 cv_ 上，被 notify_all 唤醒后
            // 回到循环顶重新竞争 leader 位（这是 cv 路径批聚合的来源）。
            const auto wait_started = collect_write_path_stats_
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            cv_.wait(lk);
            if (collect_write_path_stats_)
                queue_wait_ns_.fetch_add(NanosSince(wait_started), std::memory_order_relaxed);
        }
    }

    Status WAL::AppendInternal(const std::string& key, const std::string& value,
        RecordType type, uint64_t* sequence, bool sync) {
        if (sequence) *sequence = 0;
        if (key.size() > (std::numeric_limits<uint32_t>::max)() ||
            value.size() > (std::numeric_limits<uint32_t>::max)())
            return Status::InvalidArgument("WAL key/value is too large");
        const uint64_t payload_size = kV2HeaderSize + key.size() + value.size();
        if (payload_size >= kWalV2Flag)
            return Status::InvalidArgument("WAL record is too large");

        // CAS leader 快速路径：无锁入队 + 写者竞争 leader 批量 append。
        if (tuning_.cas_leader) {
            return AppendCasLeader(key, value, type, sequence, sync);
        }

        Status admission_error;
        if (!TryEnterWriter(&admission_error)) return admission_error;
        WriterAdmissionGuard writer_admission(this);
        LegacyTicketWaiter boundary_waiter;
        boundary_waiter.wait_boundary = sync || (sync_ && !budget_mode_);
        const auto lock_started = collect_write_path_stats_
            ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        std::unique_lock lk(mu_);
        auto finish_legacy_success = [&]() -> Status {
            lk.unlock();
            return WaitLegacyBoundary(boundary_waiter);
        };
        if (stopped_)
            return last_error_.ok()
                ? Status::IOError("WAL generation has been stopped") : last_error_;
        if (collect_write_path_stats_)
            mutex_wait_ns_.fetch_add(NanosSince(lock_started), std::memory_order_relaxed);
        if (!file_) return open_status_.ok() ? Status::IOError("WAL not open") : open_status_;
        if (!last_error_.ok()) return last_error_;
        const uint64_t assigned_sequence = next_sequence_.load(std::memory_order_relaxed);
        constexpr uint64_t kMaxSequence = kMaxAssignableSequenceNumber;
        if (assigned_sequence == 0 || assigned_sequence > kMaxSequence)
            return Status::IOError("WAL sequence space exhausted");
        next_sequence_.store(assigned_sequence + 1, std::memory_order_relaxed);
        if (sequence) *sequence = assigned_sequence;

        const uint64_t my_ticket = next_ticket_++;
        // 按批 sync：本次要求强制 fsync 则 OR 进待刷盘标志（mu_ 内，线程安全）。
        pending_sync_ |= sync;
        // 小记录也走锁外编码：8线程下 mu_ 锁竞争严重（mutex_wait=112%），
        // 锁内编码小记录（CRC+append）延长持锁时间。阈值降为 0 让所有记录
        // 走锁外编码，mu_ 只用于 append 已编码字节（短临界区）。
        // 磁盘字节与锁内编码逐字节相同。
        if (tuning_.direct_encode) {
            Status encode_error(Code::kIOError);
            std::string* record = nullptr;
            lk.unlock();
            try {
                ScopedDurationRecorder encoding_timer(encoding_duration_, collect_write_path_stats_);
                std::string& encoded = WalEncodeBuf();
                EncodeRecord(&encoded, assigned_sequence, type, key, value);
                record = &encoded;
            } catch (...) {
                lk.lock();
                WaitAppendTurn(lk, my_ticket);
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            }
            lk.lock();
            WaitAppendTurn(lk, my_ticket);
            if (!last_error_.ok())
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            try {
                active_waiters_.push_back(&boundary_waiter);
                active_buf_.append(*record);
                active_buffer_last_sequence_ = assigned_sequence;
            } catch (...) {
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            }
            ++pending_records_;
            append_ticket_.store(my_ticket + 1, std::memory_order_release);
            NotifyCvIfWaiters();
        }
        else {
            Status encode_error(Code::kIOError);
            try {
                ScopedDurationRecorder encoding_timer(encoding_duration_, collect_write_path_stats_);
                std::string payload;
                payload.reserve(static_cast<size_t>(payload_size));
                payload.push_back(static_cast<char>(kWalV2Marker));
                payload.push_back(static_cast<char>(kWalV2Version));
                payload.push_back(static_cast<char>(type));
                PutU64LE(&payload, assigned_sequence);
                PutU32LE(&payload, static_cast<uint32_t>(key.size()));
                PutU32LE(&payload, static_cast<uint32_t>(value.size()));
                payload.append(key);
                payload.append(value);

                const uint32_t crc = CRC32C::Compute(payload.data(), payload.size());
                const uint32_t length = static_cast<uint32_t>(payload.size()) | kWalV2Flag;
                std::string record;
                record.reserve(8 + payload.size());
                record.append(reinterpret_cast<const char*>(&length), sizeof(length));
                record.append(reinterpret_cast<const char*>(&crc), sizeof(crc));
                record.append(payload);
                pending_.push_back({ std::move(record), my_ticket, assigned_sequence,
                    &boundary_waiter });
            } catch (...) {
                return FailLegacyTicketLocked(my_ticket, &encode_error);
            }
            ++pending_records_;
            append_ticket_.store(next_ticket_, std::memory_order_release);
        }

        // cv 路径下 PublishProgress 必 notify_all，跟随者醒来抢 leader 位带走
        // 新记录，票号发布即可返回；强制排空会让 leader 串行独揽刷盘。
        MaybeGather(lk, my_ticket);
        while (true) {
            const bool queue_nonempty = tuning_.direct_encode
                ? !active_buf_.empty() : !pending_.empty();
            // 循环顶出口：队列已空则按票号判定返回（cv 路径）。
            if (!queue_nonempty) {
                if (my_ticket < flushed_ticket_) { return finish_legacy_success(); }
                if (my_ticket < failed_ticket_)  return last_error_;
            }

            // 无 leader：自己接任，取走当前整批去刷盘。
            if (!leader_active_ && !gathering_) {
                if (!tuning_.direct_encode && pending_.empty()) {
                    cv_.notify_all();
                    return Status::IOError("WAL group commit queue is unexpectedly empty");
                }
                leader_active_ = true;
                const size_t record_count = pending_records_;
                pending_records_ = 0;
                // 捕获本批 sync 要求并清零：I/O 期间新入队的 sync 归下一批。
                const bool batch_sync = pending_sync_;
                pending_sync_ = false;

                std::string direct;
                std::vector<LegacyTicketWaiter*> direct_waiters;
                uint64_t batch_end;
                uint64_t batch_last_sequence = 0;
                if (tuning_.direct_encode) {
                    // active_buf_ 里就是本批全部字节，无需再拼接。
                    direct.swap(active_buf_);
                    active_waiters_.swap(direct_waiters);
                    batch_last_sequence = active_buffer_last_sequence_;
                    active_buffer_last_sequence_ = 0;
                    // 只发布已经接进缓冲的票号。锁外还在编码的写者票号更高，
                    // 不能算进这批，否则他们的字节还没进 WAL 票号就被发布。
                    batch_end = append_ticket_.load(std::memory_order_relaxed);
                }
                else {
                    // swap 而非 move：pending_ 保留已分配的容量，下一批不再扩容。
                    batch_scratch_.swap(pending_);
                    batch_end = batch_scratch_.back().ticket + 1;
                    batch_last_sequence = batch_scratch_.back().last_sequence;
                }
                if (collect_write_path_stats_) {
                    batches_.fetch_add(1, std::memory_order_relaxed);
                    records_.fetch_add(record_count, std::memory_order_relaxed);
                    // 批次大小直方图：跟踪组提交聚合度（1..7 精确，>=8 归入 8）。
                    const size_t hi = record_count >= 8 ? 8 : record_count;
                    batch_size_hist_[hi].fetch_add(1, std::memory_order_relaxed);
                }

                lk.unlock();
                Status st;
                try {
                    st = FlushBatch(batch_scratch_,
                        tuning_.direct_encode ? &direct : nullptr, batch_sync,
                        batch_last_sequence,
                        tuning_.direct_encode ? &direct_waiters : nullptr);
                } catch (...) {
                    // 抛异常的 WritableFile 适配器或批缓冲分配失败
                    // 不得让 leader_active_ 或等待该票号的跟随者卡住。
                    st = Status(Code::kIOError);
                }
                if (tuning_.direct_encode) {
                    lk.lock();
                    // ★ 与 AppendBatch 相同：I/O 期间挂进来的新记录不能被
                    // swap-back 丢弃，仅当 active_buf_ 为空时才归还容量。
                    if (active_buf_.empty()) {
                        direct.clear();
                        active_buf_.swap(direct);
                    }
                }
                else {
                    batch_scratch_.clear();
                    lk.lock();
                }

                leader_active_ = false;
                if (st.ok()) {
                    if (batch_end > flushed_ticket_) flushed_ticket_ = batch_end;
                }
                else {
                    FailLegacyQueueLocked(&st);
                }
                PublishProgress();

                // 票号已发布即返回（cv 路径）：follower 会被 notify_all 唤醒接手。
                if (my_ticket < flushed_ticket_) { return finish_legacy_success(); }
                if (my_ticket < failed_ticket_)  return last_error_;
                continue;
            }

            // follower（cv 路径）：持锁睡在 cv_ 上，被 notify_all 唤醒后
            // 回到循环顶重新竞争 leader 位（这是 cv 路径批聚合的来源）。
            const auto wait_started = collect_write_path_stats_
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            cv_.wait(lk);
            if (collect_write_path_stats_)
                queue_wait_ns_.fetch_add(NanosSince(wait_started), std::memory_order_relaxed);
        }
    }

    // 调用时持有 mu_：追加/同步失败可能留下残缺的 WAL 尾部。令所有
    // 已预留的票号失败，丢弃之后排队的字节，并拒绝后续追加，
    // 从而不会有记录写入这个可能残缺的尾部之后。
    void WAL::FailLegacyQueueLocked(Status* error) {
        if (last_error_.ok()) last_error_ = std::move(*error);
        if (failed_ticket_ < next_ticket_) failed_ticket_ = next_ticket_;
        pending_.clear();
        active_buf_.clear();
        active_waiters_.clear();
        pending_records_ = 0;
        pending_sync_ = false;
    }

    // 调用时持有 mu_ 且 append_ticket_ == my_ticket：按顺序让当前生产者的
    // 票号失败，然后唤醒下一个编码者。这样可堵上票号空洞，且不会跳过
    // 仍在运行的直接编码者的票号。
    Status WAL::FailLegacyTicketLocked(uint64_t my_ticket, Status* error) {
        FailLegacyQueueLocked(error);
        append_ticket_.store(my_ticket + 1, std::memory_order_release);
        PublishProgress();
        // 即使原始粘性错误带有动态分配的消息，也要保持这条恢复返回路径
        // 不分配内存。
        return Status(Code::kIOError);
    }

    // 在 mu_ 内发布进度镜像，然后唤醒 cv 等待者。
    // cv 路径下必 notify_all（跟随者靠它醒来接手下一批）；RetireGeneration
    // 在等排空时也依赖这一广播被唤醒。
    void WAL::PublishProgress() {
        cv_.notify_all();
    }

    // 仅在「这次刷盘真的会 fsync」且还有别的写者正要入队时等待。
    // 单线程或队列里已经有跟随者时立即返回，避免白等。
    // C1 自适应聚批：不再固定睡满 group_commit_us——按 1µs 片轮询队列，
    // 连续两片（≈2µs）无新票号即认为到达流停了，立刻带队刷盘；上限仍是
    // group_commit_us。高并发下聚批效果不变，稀疏并发下不再白付全额窗口。
    //
    // ★ 聚批仅在 sync_ || pending_sync_ 时触发——sync_wal=false 时不聚批。
    //   原因: sync_wal=false 时不需要 fsync，leader 不需要等待更多写者聚合。
    //   若放宽此条件在 !sync_ 时也聚批，leader 在锁外 sleep_for 轮询期间
    //   释放 mu_，follower 发现 gathering_=true && leader_active_=false，
    //   既不能接手 leader 也不能被聚批，只能 cv_.wait 睡眠等待。
    //   高并发下 sleep_for 实际调度延迟达数毫秒，大量 follower 堆积在 cv wait，
    //   导致读写路径全面阻塞（实测读吞吐从 800k 暴跌到 8066 ops/s，
    //   p99 从 22µs 飙到 3700µs）。
    void WAL::MaybeGather(std::unique_lock<std::mutex>& lk, uint64_t my_ticket) {
        if (budget_mode_ || tuning_.group_commit_us == 0) return;
        if (gathering_ || leader_active_) return;
        if (!sync_ && !pending_sync_) return;
        if ((writer_admission_state_.load(std::memory_order_acquire) &
            kWriterAdmissionCountMask) < 2) return;
        if (next_ticket_ > my_ticket + 1) return;
        gathering_ = true;
        ScopedDurationRecorder group_commit_wait_timer(
            group_commit_wait_duration_, collect_write_path_stats_);
        const auto deadline = std::chrono::steady_clock::now() +
            std::chrono::microseconds(tuning_.group_commit_us);
        uint64_t last_seen = next_ticket_;
        int idle_slices = 0;
        lk.unlock();
        while (std::chrono::steady_clock::now() < deadline) {
            // 自旋约 1µs 替代 sleep_for：Windows 上 sleep_for(1µs) 的实际调度
            // 粒度约 1ms，会让「连续两片 ≈2µs 无新票号即停止」的判据失效、
            // 聚批窗口被拉长到毫秒级。pause 自旋既让出流水线又不睡进内核，
            // 1µs 片的时间语义成立，且期间写者仍可持 mu_ 入队。
            const auto slice_end = std::chrono::steady_clock::now() +
                std::chrono::microseconds(1);
            while (std::chrono::steady_clock::now() < slice_end) LSM_CPU_PAUSE();
            lk.lock();
            const uint64_t now_ticket = next_ticket_;
            lk.unlock();
            if (now_ticket != last_seen) {
                last_seen = now_ticket;
                idle_slices = 0;
            }
            else if (++idle_slices >= 2) {
                break;   // 队列停增：不再等满窗口
            }
        }
        lk.lock();
        gathering_ = false;
    }

    std::string WAL::SegmentPath(uint32_t index) const {
        if (!segment_switch_) return path_;
        if (index == 0) return segment_stem_ + ".log";
        return segment_stem_ + "_" + std::to_string(index) + ".log";
    }

    Status WAL::AdoptWritable(std::unique_ptr<WritableFile>* slot,
        std::unique_ptr<WritableFile> raw) {
        if (!raw) return Status::IOError("WAL segment not open");
        if (tuning_.write_buffer_bytes > 0)
            raw = std::make_unique<BufferedWritableFile>(std::move(raw),
                tuning_.write_buffer_bytes);
        if (tuning_.preallocate_bytes > 0)
            raw->SetPreallocation(tuning_.preallocate_bytes);
        *slot = std::move(raw);
        return Status::OK();
    }

    void WAL::DiscardReadySegments() {
        // DB 元数据回调一旦提交了 generation 高水位标记，所有已准备的段
        // 都属于权威重放集合。关闭其句柄但保留文件：若在此删除它们，
        // 成功的 MANIFEST 发布会在下次 Open 时
        // 看起来像数据丢失。
        if (metadata_callbacks_.publish_segments) {
            next_.reset();
            for (auto& seg : segment_pool_) seg.file.reset();
            segment_pool_.clear();
            next_path_.clear();
            next_index_ = 0;
            return;
        }
        // 独立/旧版 WAL 没有外部发布锚点。删除任何路径前先关闭所有
        // 已准备的句柄，并从最高段号向下删除。
        const std::string first_prepared = next_path_;
        next_.reset();
        for (auto& seg : segment_pool_) seg.file.reset();

        bool can_delete_lower = true;
        for (auto it = segment_pool_.rbegin(); it != segment_pool_.rend(); ++it) {
            if (it->path.empty()) continue;
            const Status removed = FileSystem::Default()->DeleteFile(it->path);
            if (!removed.ok() && !removed.IsNotFound()) {
                std::fprintf(stderr,
                    "[lsm] failed to discard prepared WAL segment %s: %s\n",
                    it->path.c_str(), removed.ToString().c_str());
                can_delete_lower = false;
                break;
            }
        }
        if (can_delete_lower && !first_prepared.empty()) {
            const Status removed = FileSystem::Default()->DeleteFile(first_prepared);
            if (!removed.ok() && !removed.IsNotFound())
                std::fprintf(stderr,
                    "[lsm] failed to discard prepared WAL segment %s: %s\n",
                    first_prepared.c_str(), removed.ToString().c_str());
        }
        segment_pool_.clear();
        next_path_.clear();
        next_index_ = 0;
    }

    // 一次预建最多 8 个空段，目录只同步一次。封口时从池里取，不再每个
    // 10ms 窗口都建文件并 SyncDir。已经写入的段不覆盖、不删除，恢复还要读。
    Status WAL::CommitSegmentRange(uint32_t first_segment, uint32_t last_segment) {
        if (!metadata_callbacks_.publish_segments) return Status::OK();
        ScopedDurationRecorder metadata_timer(metadata_commit_duration_, collect_write_path_stats_);
        try { return metadata_callbacks_.publish_segments(first_segment, last_segment); }
        catch (const std::exception& e) {
            return Status::IOError(std::string("WAL segment metadata callback threw: ") + e.what());
        }
        catch (...) { return Status::IOError("WAL segment metadata callback threw"); }
    }

    // B18：武装下一次边界提交暂停。先清 entered/release 再置 pause，
    // 保证 Wait/Release 观察到的状态属于本次武装（与 WR-D1 钩子同序）。
    void WAL::PauseNextDurableBoundaryCommitForTesting() noexcept {
        g_boundary_pause_release.store(false, std::memory_order_release);
        g_boundary_pause_entered.store(false, std::memory_order_release);
        g_pause_next_boundary.store(true, std::memory_order_release);
    }

    bool WAL::WaitPausedDurableBoundaryEnteredForTesting(int timeout_ms) noexcept {
        std::unique_lock lk(g_boundary_pause_mu);
        return g_boundary_pause_cv.wait_for(lk,
            std::chrono::milliseconds(timeout_ms), [] {
                return g_boundary_pause_entered.load(std::memory_order_acquire);
            });
    }

    void WAL::ReleasePausedDurableBoundaryForTesting() noexcept {
        std::lock_guard lk(g_boundary_pause_mu);
        g_boundary_pause_release.store(true, std::memory_order_release);
        g_boundary_pause_cv.notify_all();
    }

    Status WAL::ReserveDurableBoundary(WalBoundaryQueue::Reservation* reservation) {
        if (!reservation || !metadata_callbacks_.reserve_boundary) return Status::OK();
        try {
            return metadata_callbacks_.reserve_boundary(reservation);
        }
        catch (const std::exception& e) {
            return Status::IOError(std::string("WAL boundary reservation threw: ") + e.what());
        }
        catch (...) { return Status(Code::kIOError); }
    }

    // 调用者必须持有 durable_sync_order_mu_，并且刚刚完成对应文件的 Sync。
    // ordinal 与 reservation.Publish 位于同一个线性化区间；queue 到达顺序
    // 因而严格等于真实 Sync 顺序，而不是 callback/线程调度顺序。
    void WAL::PublishDurableBoundaryLocked(WalBoundaryQueue::Reservation* reservation,
        uint32_t segment, uint64_t durable_size, uint64_t last_sequence) noexcept {
        if (!reservation || !static_cast<bool>(*reservation)) return;
        const uint64_t ordinal = ++next_durable_sync_ordinal_;
        reservation->Publish(metadata_callbacks_.generation, segment, durable_size,
            last_sequence, ordinal);
    }

    Status WAL::WaitLegacyBoundary(LegacyTicketWaiter& waiter) {
        if (!waiter.wait_boundary || !waiter.completion) return Status::OK();
        Status result;
        try { result = waiter.completion->Wait(); }
        catch (...) { result = Status(Code::kIOError); }
        if (!result.ok()) {
            std::lock_guard<std::mutex> lk(mu_);
            if (last_error_.ok()) last_error_ = result;
        }
        return result;
    }

    Status WAL::WaitCasBoundary(const std::shared_ptr<WalGroupCompletion>& completion,
        bool wait_boundary) {
        if (!wait_boundary || !completion) return Status::OK();
        Status result;
        try { result = completion->Wait(); }
        catch (...) { result = Status(Code::kIOError); }
        if (!result.ok()) {
            std::lock_guard<std::mutex> lk(mu_);
            if (last_error_.ok()) last_error_ = result;
        }
        return result;
    }

    Status WAL::CommitDurableBoundary(uint32_t segment, uint64_t durable_size,
        uint64_t last_sequence) {
        if (!metadata_callbacks_.durable_boundary) return Status::OK();
        // B18 测试暂停点：one-shot exchange 消费武装。四个调用点均已释放
        // mu_/io_mu_（见 wal.h 声明处注释），此处不持任何 WAL 内部锁，
        // 暂停期间其他写者/封口可继续推进，从而确定性制造跨段乱序提交。
        if (g_pause_next_boundary.exchange(false, std::memory_order_acq_rel)) {
            std::unique_lock lk(g_boundary_pause_mu);
            g_boundary_pause_entered.store(true, std::memory_order_release);
            g_boundary_pause_cv.notify_all();
            g_boundary_pause_cv.wait(lk, [] {
                return g_boundary_pause_release.load(std::memory_order_acquire);
            });
        }
        // 从此处才开始计 durable boundary；前面的确定性测试暂停不属于运行成本。
        ScopedDurationRecorder boundary_timer(durable_boundary_duration_,
            collect_write_path_stats_);
        ScopedDurationRecorder metadata_timer(metadata_commit_duration_, collect_write_path_stats_);
        try { return metadata_callbacks_.durable_boundary(segment, durable_size, last_sequence);}
        catch (const std::exception& e) {
            return Status::IOError(std::string("WAL durable-boundary callback threw: ") + e.what());
        }
        catch (...) { return Status::IOError("WAL durable-boundary callback threw"); }
    }

    Status WAL::PrepareNextSegment() {
        if (!segment_switch_) return Status::OK();
        // 文件创建发生在 io_mu_ 之外，因此追加可以继续进行。用一把
        // 独立闸门覆盖这段时间，串行化段的预创建与发布流程。
        // Reset 当前不获取该锁，也不在此处枚举或删除段路径。
        std::lock_guard<std::mutex> prepare(segment_prepare_mu_);
        constexpr int kPool = 8;
        uint32_t begin = 0;
        int need = 0;
        std::vector<ReadySegment> made;
        {
            std::lock_guard<std::mutex> io(io_mu_);
            const int have = (next_ ? 1 : 0) + static_cast<int>(segment_pool_.size());
            if (have >= kPool) return Status::OK();
            need = kPool - have;
            const uint64_t first = static_cast<uint64_t>(segment_index_) +
                static_cast<uint64_t>(have) + 1;
            const uint64_t max_index = (std::numeric_limits<uint32_t>::max)();
            if (first > max_index)
                return Status::IOError("WAL segment index space exhausted");
            // 使用剩余的可表示索引，而不是让 uint32 段计数器
            // 回绕到零（即基础 WAL 文件名）。
            const uint64_t available = max_index - first + 1;
            if (available < static_cast<uint64_t>(need))
                need = static_cast<int>(available);
            begin = static_cast<uint32_t>(first);

            // 在创建任何文件之前预留发布容量。接下来对 segment_pool_ 的
            // push_back() 绝不能在 next_ 或任一段句柄开始发布之后
            // 再分配内存。
            try {
                segment_pool_.reserve(segment_pool_.size() +
                    static_cast<size_t>(need));
            }
            catch (const std::exception& e) {
                return Status::IOError(
                    std::string("cannot reserve WAL segment pool: ") + e.what());
            }
            catch (...) {
                return Status::IOError("cannot reserve WAL segment pool");
            }
        }
        try {
            made.reserve(static_cast<size_t>(need));
        }
        catch (const std::exception& e) {
            return Status::IOError(
                std::string("cannot reserve prepared WAL segments: ") + e.what());
        }
        catch (...) {
            return Status::IOError("cannot reserve prepared WAL segments");
        }
        for (int i = 0; i < need; ++i) {
            ReadySegment seg;
            seg.index = begin + static_cast<uint32_t>(i);
            seg.path = SegmentPath(seg.index);
            std::unique_ptr<WritableFile> raw;
            // CreateFileDurable(replace_existing=true)：临时名创建 + 原子 rename，
            //   Windows 下目录项落盘。崩溃残留的同名段只可能是空 prebuild 孤儿
            //   （非空的未提交段已在重开时被拒绝），替换空孤儿安全且让目录项重新
            //   持久；替换非空文件被原语 fail-closed 拒绝，绝不截断已确认记录。
            Status st = FileSystem::Default()->CreateFileDurable(seg.path, &raw, true);
            if (!st.ok()) {
                // 预创建失败后，从最高段号向下删除已生成的后缀段。
                // 遇到首个删除错误即停止，使剩余文件仍是活动段之后的
                // 连续前缀，可以继续复用。
                for (auto& item : made) item.file.reset();
                for (auto it = made.rbegin(); it != made.rend(); ++it) {
                    const Status removed = FileSystem::Default()->DeleteFile(it->path);
                    if (!removed.ok() && !removed.IsNotFound()) break;
                }
                return st;
            }
            st = AdoptWritable(&seg.file, std::move(raw));
            if (!st.ok()) {
                seg.file.reset();
                const Status current_removed = FileSystem::Default()->DeleteFile(seg.path);
                for (auto& item : made) item.file.reset();
                if (current_removed.ok() || current_removed.IsNotFound()) {
                    for (auto it = made.rbegin(); it != made.rend(); ++it) {
                        const Status removed = FileSystem::Default()->DeleteFile(it->path);
                        if (!removed.ok() && !removed.IsNotFound()) break;
                    }
                }
                return st;
            }
            st = seg.file->Sync();
            if (!st.ok()) {
                seg.file.reset();
                const Status current_removed = FileSystem::Default()->DeleteFile(seg.path);
                for (auto& item : made) item.file.reset();
                if (current_removed.ok() || current_removed.IsNotFound()) {
                    for (auto it = made.rbegin(); it != made.rend(); ++it) {
                        const Status removed = FileSystem::Default()->DeleteFile(it->path);
                        if (!removed.ok() && !removed.IsNotFound()) break;
                    }
                }
                return st;
            }
            made.push_back(std::move(seg));
        }
        const Status dir = FileSystem::Default()->SyncDir(ParentDir(segment_stem_));
        if (!dir.ok()) {
            for (auto& item : made) item.file.reset();
            for (auto it = made.rbegin(); it != made.rend(); ++it) {
                const Status removed = FileSystem::Default()->DeleteFile(it->path);
                if (!removed.ok() && !removed.IsNotFound()) break;
            }
            return dir;
        }
        segment_dirs_.fetch_add(1, std::memory_order_relaxed);
        Status metadata_status = CommitSegmentRange(begin,
            begin + static_cast<uint32_t>(need) - 1);
        if (!metadata_status.ok()) {
            std::lock_guard<std::mutex> lk(mu_);
            if (last_error_.ok()) last_error_ = metadata_status;
            return metadata_status; // 保留文件：MANIFEST 提交结果可能不确定
        }
        std::lock_guard<std::mutex> io(io_mu_);
        const int have = (next_ ? 1 : 0) + static_cast<int>(segment_pool_.size());
        if (static_cast<uint64_t>(segment_index_) +
            static_cast<uint64_t>(have) + 1 != static_cast<uint64_t>(begin)) {
            Status mismatch = Status::Corruption(
                "WAL segment publication state changed after MANIFEST high-water commit");
            {
                std::lock_guard<std::mutex> lk(mu_);
                if (last_error_.ok()) last_error_ = mismatch;
            }
            return mismatch; // 这些文件已被 MANIFEST 引用；绝不可在此删除
        }
        for (auto& seg : made) {
            if (!next_) {
                next_ = std::move(seg.file);
                next_path_ = std::move(seg.path);
                next_index_ = seg.index;
            }
            else {
                segment_pool_.push_back(std::move(seg));
            }
        }
        return Status::OK();
    }

    void WAL::SyncFileInPlace() {
        Status st;
        uint32_t synced_segment = 0;
        uint64_t synced_size = 0;
        uint64_t synced_sequence = 0;
        bool did_sync = false;
        bool queued_boundary = false;
        bool flush_attempted = false;
        WalBoundaryQueue::Reservation boundary_reservation;
        if (metadata_callbacks_.reserve_boundary) {
            st = ReserveDurableBoundary(&boundary_reservation);
            if (!st.ok()) {
                std::lock_guard<std::mutex> lk(mu_);
                if (last_error_.ok()) last_error_ = st;
                return;
            }
        }
        {
            std::lock_guard<std::mutex> io(io_mu_);
            if (!file_) {
                boundary_reservation.Cancel(Status(Code::kIOError));
                return;
            }
            if (collect_write_path_stats_)
                flush_to_os_calls_.fetch_add(1, std::memory_order_relaxed);
            const auto flush_started = collect_write_path_stats_
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            flush_attempted = true;
            st = file_->Flush();
            if (collect_write_path_stats_)
                flush_to_os_ns_.fetch_add(NanosSince(flush_started), std::memory_order_relaxed);
            if (st.ok()) {
                if (collect_write_path_stats_)
                    sync_calls_.fetch_add(1, std::memory_order_relaxed);
                const auto sync_started = collect_write_path_stats_
                    ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
                {
                    std::lock_guard<std::mutex> sync_order(durable_sync_order_mu_);
                    st = file_->Sync();
                    if (st.ok()) {
                        synced_segment = segment_index_;
                        synced_size = file_->Size();
                        synced_sequence = active_segment_last_sequence_;
                        did_sync = true;
                        if (synced_size != 0 && synced_sequence == 0 &&
                            (metadata_callbacks_.reserve_boundary ||
                                metadata_callbacks_.durable_boundary)) {
                            st = Status::Corruption(
                                "nonempty WAL segment has no durable sequence boundary");
                        }
                        else if (synced_size != 0 && boundary_reservation) {
                            PublishDurableBoundaryLocked(&boundary_reservation,
                                synced_segment, synced_size, synced_sequence);
                            queued_boundary = true;
                        }
                        unsynced_bytes_.store(0, std::memory_order_relaxed);
                    }
                }
                if (collect_write_path_stats_)
                    sync_ns_.fetch_add(NanosSince(sync_started), std::memory_order_relaxed);
            }
        }
        if (boundary_reservation) {
            if (st.ok() && did_sync && synced_size == 0)
                boundary_reservation.Cancel(Status(Code::kIOError));
            else if (flush_attempted && !queued_boundary)
                boundary_reservation.FailUncertain(st.ok()
                    ? Status(Code::kIOError) : st);
            else if (!queued_boundary)
                boundary_reservation.Cancel(st.ok() ? Status(Code::kIOError) : st);
        }
        if (st.ok() && did_sync && synced_size != 0 && !queued_boundary) {
            if (synced_sequence == 0 && metadata_callbacks_.durable_boundary)
                st = Status::Corruption("nonempty WAL segment has no durable sequence boundary");
            else
                st = CommitDurableBoundary(synced_segment, synced_size, synced_sequence);
        }
        if (!st.ok()) {
            std::lock_guard<std::mutex> lk(mu_);
            if (last_error_.ok()) last_error_ = st;
        }
    }

    void WAL::FinalSync() {
        if (final_sync_done_.exchange(true, std::memory_order_acq_rel)) return;
        SyncFileInPlace();
        std::lock_guard<std::mutex> io(io_mu_);
        if (metadata_callbacks_.publish_segments) {
            // 每个已准备的段在句柄发布之前，都已跨过 MANIFEST 高水位
            // 提交点。若在此删除这些文件，正常关闭或中止 DB 轮转后，
            // 持久化元数据将指向缺失的段。
            // 因此只关闭句柄，但保留这些已提交的空段文件，
            // 供恢复/重新打开使用。
            next_.reset();
            for (auto& segment : segment_pool_) segment.file.reset();
        }
        else {
            // 没有权威元数据所有者的独立/旧版 WAL，
            // 在最终关闭时仍可丢弃推测性预建的文件。
            DiscardReadySegments();
        }
    }

    // 把当前文件封口并在锁外刷盘，写者改往下一段追加。
    // 非编号 WAL 或新段打不开时退回原文件内刷盘。
    void WAL::SealActiveSegment() {
        if (!segment_switch_) {
            SyncFileInPlace();
            return;
        }
        bool need_prepare = false;
        {
            std::lock_guard<std::mutex> io(io_mu_);
            need_prepare = !next_;
        }
        if (need_prepare) {
            Status prep = PrepareNextSegment();
            if (!prep.ok()) {
                std::fprintf(stderr,
                    "[lsm] WAL segment prepare failed, syncing in place: %s\n",
                    prep.ToString().c_str());
                SyncFileInPlace();
                return;
            }
        }
        // mu_ 必须包住指针替换。Append 在 mu_ 下读 file_，而
        // sealed = move(file_); file_ = move(next_); 中间 file_ 为空。
        // 只拿 io_mu_ 时写线程会读到空句柄，返回 "WAL not open"。
        // 本路径的锁序为先 mu_ 再 io_mu_（Reset 不组合持有这两把锁：
        // 它在 2043 行释放 mu_ 后才 StopAndSync）。落盘在两把锁之外。
        Status failed;
        std::unique_ptr<WritableFile> sealed;
        uint32_t sealed_segment_index = 0;
        uint64_t sealed_last_sequence = 0;
        bool sync_in_place = false;
        {
            std::lock_guard<std::mutex> commit(mu_);
            std::lock_guard<std::mutex> io(io_mu_);
            if (!file_) return;
            if (unsynced_bytes_.load(std::memory_order_relaxed) == 0) return;
            if (collect_write_path_stats_)
                flush_to_os_calls_.fetch_add(1, std::memory_order_relaxed);
            const auto flush_started = collect_write_path_stats_
                ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
            failed = file_->Flush();
            if (collect_write_path_stats_)
                flush_to_os_ns_.fetch_add(NanosSince(flush_started), std::memory_order_relaxed);
            if (!failed.ok()) {
                // 排空失败就留在原文件上，下一次再试。
            }
            else if (!next_) {
                sync_in_place = true;
            }
            else {
                sealed_segment_index = segment_index_;
                sealed_last_sequence = active_segment_last_sequence_;
                sealed = std::move(file_);
                file_ = std::move(next_);
                segment_index_ = next_index_;
                active_segment_last_sequence_ = 0;
                next_path_.clear();
                unsynced_bytes_.store(0, std::memory_order_relaxed);
                if (!segment_pool_.empty()) {
                    next_ = std::move(segment_pool_.front().file);
                    next_path_ = std::move(segment_pool_.front().path);
                    next_index_ = segment_pool_.front().index;
                    segment_pool_.erase(segment_pool_.begin());
                }
                else {
                    next_.reset();
                    next_index_ = 0;
                }
            }
        }
        if (!failed.ok()) {
            std::lock_guard<std::mutex> lk(mu_);
            last_error_ = failed;
            return;
        }
        if (sync_in_place) {
            SyncFileInPlace();
            return;
        }
        if (!sealed) return;
        // 目录项在预建这一批空段时已经同步过。这里只刷封口文件的数据，
        // 避免每个 10ms 窗口都对目录做一次 FlushFileBuffers。
        WalBoundaryQueue::Reservation boundary_reservation;
        Status st = Status::OK();
        if (metadata_callbacks_.reserve_boundary) {
            // 已经切换到新活动段，但旧句柄尚未 Sync。预约等待不持有 mu_/io_mu_，
            // 新段写入可以继续，且旧 descriptor 资源一定在不可逆 Sync 前取得。
            st = ReserveDurableBoundary(&boundary_reservation);
            if (!st.ok()) {
                std::lock_guard<std::mutex> lk(mu_);
                if (last_error_.ok()) last_error_ = st;
                return;
            }
        }
        if (collect_write_path_stats_)
            sync_calls_.fetch_add(1, std::memory_order_relaxed);
        const auto sync_started = collect_write_path_stats_
            ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
        uint64_t sealed_size = 0;
        bool queued_boundary = false;
        {
            // sealed handle 不再参与 Append；只需和其它所有真实 WAL Sync 竞争
            // 全代际顺序门闩，不能依赖 io_mu_（它已保护新活动段）。
            std::lock_guard<std::mutex> sync_order(durable_sync_order_mu_);
            st = sealed->Sync();
            if (st.ok()) {
                sealed_size = sealed->Size();
                if (sealed_size != 0 && sealed_last_sequence == 0 &&
                    (metadata_callbacks_.reserve_boundary ||
                        metadata_callbacks_.durable_boundary)) {
                    st = Status::Corruption(
                        "sealed WAL segment has no durable sequence boundary");
                }
                else if (sealed_size != 0 && boundary_reservation) {
                    PublishDurableBoundaryLocked(&boundary_reservation,
                        sealed_segment_index, sealed_size, sealed_last_sequence);
                    queued_boundary = true;
                }
            }
        }
        if (collect_write_path_stats_)
            sync_ns_.fetch_add(NanosSince(sync_started), std::memory_order_relaxed);
        if (!st.ok()) {
            boundary_reservation.FailUncertain(st);
        }
        else if (sealed_size != 0 && !queued_boundary) {
            st = CommitDurableBoundary(sealed_segment_index, sealed_size,
                sealed_last_sequence);
        }
        else if (boundary_reservation) {
            boundary_reservation.Cancel(Status(Code::kIOError));
        }
        if (!st.ok()) {
            std::lock_guard<std::mutex> lk(mu_);
            if (last_error_.ok()) last_error_ = st;
        }
    }

    void WAL::SyncLoop() {
        // 测试注入的失败必须在线程退出前被消费。StopAndSync 先置
        // stop_sync_ 再 join；若本线程还没进入 wait，循环条件直接为假，
        // 只在 wait 返回后检查会丢掉这次失败，轮转就会把旧 WAL 的最终
        // Sync 当成成功。循环结束后再看一次标志。
        while (!stop_sync_.load(std::memory_order_acquire)) {
            if (segment_switch_) {
                bool need_prepare = false;
                {
                    std::lock_guard<std::mutex> io(io_mu_);
                    need_prepare = !next_;
                }
                if (need_prepare) (void)PrepareNextSegment();
            }
            std::unique_lock<std::mutex> lk(sync_mu_);
            const auto slice = tuning_.sync_interval_us > 0
                ? std::chrono::microseconds(tuning_.sync_interval_us)
                : std::chrono::milliseconds(20);
            sync_cv_.wait_for(lk, slice, [this] {
                return stop_sync_.load(std::memory_order_acquire) ||
                    fail_sync_loop_for_testing_.load(std::memory_order_acquire) ||
                    (tuning_.bytes_per_sync > 0 &&
                        unsynced_bytes_.load(std::memory_order_relaxed) >=
                        tuning_.bytes_per_sync);
                });
            if (fail_sync_loop_for_testing_.exchange(false, std::memory_order_acq_rel))
                throw std::runtime_error("injected WAL sync loop exception");
            if (stop_sync_.load(std::memory_order_acquire)) break;
            // 被字节阈值唤醒（而非超时）时立即处理，不受定时片约束；
            // 提交侧每次 Flush 后 notify，阈值触发不再等下一个时间片。
            const uint64_t pending = unsynced_bytes_.load(std::memory_order_relaxed);
            const bool due = pending > 0 &&
                (tuning_.sync_interval_us > 0 ||
                    (tuning_.bytes_per_sync > 0 && pending >= tuning_.bytes_per_sync));
            lk.unlock();
            if (due) SealActiveSegment();
        }
        if (fail_sync_loop_for_testing_.exchange(false, std::memory_order_acq_rel))
            throw std::runtime_error("injected WAL sync loop exception");
    }

    // leader 专用：整批一次 Append + 可选 Sync（在 mu_ 外执行）。
    // direct_buf 非空=就地编码路径（字节已拼好，零拷贝直接写）；
    // 否则把 batch 各记录拼进成员 io_buf_（容量跨批复用）。
    // batch_sync=本批有写者要求强制 fsync；与全局 sync_ 取 OR 决定是否 Sync。
    Status WAL::FlushBatch(const std::vector<PendingWrite>& batch,
        const std::string* direct_buf, bool batch_sync, uint64_t last_sequence,
        const std::vector<LegacyTicketWaiter*>* direct_waiters) {
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (!last_error_.ok()) return last_error_;
        }
        const std::string* payload_buf = direct_buf;
        if (!direct_buf) {
            ScopedDurationRecorder buffer_timer(batch_buffer_build_duration_,
                collect_write_path_stats_);
            size_t total = 0;
            for (const auto& p : batch) total += p.record.size();
            // io_buf_ 是成员，容量跨批复用；计时包含长度求和、reserve 与逐条拼接。
            io_buf_.clear();
            if (io_buf_.capacity() < total) io_buf_.reserve(total);
            for (const auto& p : batch) io_buf_.append(p.record);
            payload_buf = &io_buf_;
        }
        const size_t written_bytes = payload_buf->size();
        if (written_bytes == 0) return Status::OK();
        if (last_sequence == 0 && metadata_callbacks_.durable_boundary)
            return Status::Corruption("WAL durable Sync batch has no last record sequence");

        const bool need_sync = batch_sync || (sync_ && !budget_mode_);
        WalBoundaryQueue::Reservation boundary_reservation;
        std::shared_ptr<WalGroupCompletion> boundary_completion;
        if (need_sync && metadata_callbacks_.reserve_boundary) {
            // 必须在 io_mu_ 和 DB/WAL 写入锁之外预约；队列满的背压绝不能阻塞
            // 正在推进 Append/Sync 的线程，也不能让已写入的 batch 丢失证明槽位。
            Status reserve_status = ReserveDurableBoundary(&boundary_reservation);
            if (!reserve_status.ok()) return reserve_status;
            boundary_completion = boundary_reservation.completion();
            // flushed_ticket_ 仍只表示 WAL I/O 完成。先在 mu_ 下把 token 交给批内
            // 每个逻辑等待者，随后 leader 才可能发布 flushed_ticket_ 唤醒它们。
            {
                std::lock_guard<std::mutex> lk(mu_);
                if (direct_waiters) {
                    for (auto* waiter : *direct_waiters)
                        if (waiter) waiter->completion = boundary_completion;
                }
                else {
                    for (const auto& pending : batch)
                        if (pending.waiter) pending.waiter->completion = boundary_completion;
                }
            }
        }

        bool kick_sync = false;
        bool did_sync = false;
        bool append_attempted = false;
        bool queued_boundary = false;
        uint32_t synced_segment = 0;
        uint64_t synced_size = 0;
        uint64_t synced_sequence = 0;
        Status st;
        {
            std::unique_lock<std::mutex> io(io_mu_, std::defer_lock);
            {
                ScopedDurationRecorder io_wait_timer(io_mutex_wait_duration_,
                    collect_write_path_stats_);
                io.lock();
            }
            if (!file_) {
                st = Status::IOError("WAL not open");
                boundary_reservation.Cancel(st);
                return st;
            }
            if (tuning_.preallocate_bytes > 0) {
                ScopedDurationRecorder prepare_timer(prepare_write_duration_,
                    collect_write_path_stats_);
                Status prep = file_->PrepareWrite(file_->Size(), written_bytes);
                if (!prep.ok()) {
                    boundary_reservation.Cancel(prep);
                    return prep;
                }
            }
            if (collect_write_path_stats_)
                append_io_calls_.fetch_add(1, std::memory_order_relaxed);
            const auto append_started = collect_write_path_stats_
                ? std::chrono::steady_clock::now()
                : std::chrono::steady_clock::time_point{};
            append_attempted = true;
            st = file_->Append(Slice(*payload_buf));
            if (collect_write_path_stats_)
                append_io_ns_.fetch_add(NanosSince(append_started), std::memory_order_relaxed);
            if (!st.ok()) {
                boundary_reservation.FailUncertain(st);
                return st;
            }
            active_segment_last_sequence_ = last_sequence;
            bytes_.fetch_add(written_bytes, std::memory_order_relaxed);

            // 落盘判定（持久性契约，不可削弱）：显式 sync 始终逐批 Sync；
            // 全局 strict 模式也逐批 Sync；预算模式的普通写仅 Flush 到 OS。
            if (need_sync) {
                if (collect_write_path_stats_)
                    sync_calls_.fetch_add(1, std::memory_order_relaxed);
                const auto sync_started = collect_write_path_stats_
                    ? std::chrono::steady_clock::now()
                    : std::chrono::steady_clock::time_point{};
                {
                    // io_mu_ 串行化当前活动段；此额外门闩同时覆盖封口句柄 Sync，
                    // 使 ordinal、真实 Sync 与 descriptor 发布具有全代际唯一顺序。
                    std::lock_guard<std::mutex> sync_order(durable_sync_order_mu_);
                    st = file_->Sync();
                    if (st.ok()) {
                        did_sync = true;
                        synced_segment = segment_index_;
                        synced_size = file_->Size();
                        synced_sequence = active_segment_last_sequence_;
                        if (boundary_reservation) {
                            PublishDurableBoundaryLocked(&boundary_reservation,
                                synced_segment, synced_size, synced_sequence);
                            queued_boundary = true;
                        }
                    }
                }
                if (collect_write_path_stats_)
                    sync_ns_.fetch_add(NanosSince(sync_started), std::memory_order_relaxed);
                if (!st.ok()) {
                    boundary_reservation.FailUncertain(st);
                    return st;
                }
                if (budget_mode_) {
                    // 显式 sync 已整文件落盘；在 io_mu_ 内与封口线程串行清零。
                    unsynced_bytes_.fetch_add(written_bytes, std::memory_order_relaxed);
                    unsynced_bytes_.store(0, std::memory_order_relaxed);
                }
            }
            else if (budget_mode_) {
                if (collect_write_path_stats_)
                    flush_to_os_calls_.fetch_add(1, std::memory_order_relaxed);
                const auto flush_started = collect_write_path_stats_
                    ? std::chrono::steady_clock::now()
                    : std::chrono::steady_clock::time_point{};
                st = file_->Flush();
                if (collect_write_path_stats_)
                    flush_to_os_ns_.fetch_add(NanosSince(flush_started), std::memory_order_relaxed);
                if (!st.ok()) return st;
                unsynced_bytes_.fetch_add(written_bytes, std::memory_order_relaxed);
                kick_sync = true;
            }
        }
        if (boundary_reservation) {
            // 理论上仅剩无 Sync 的意外控制流；一旦 Append 已执行，不能归类为
            // 明确未写入，必须以 uncertain 结束并释放 generation fence。
            if (append_attempted && !queued_boundary)
                boundary_reservation.FailUncertain(st.ok() ? Status(Code::kIOError) : st);
            else if (!queued_boundary)
                boundary_reservation.Cancel(st.ok() ? Status(Code::kIOError) : st);
        }
        if (did_sync && !queued_boundary) {
            st = CommitDurableBoundary(synced_segment, synced_size, synced_sequence);
            if (!st.ok()) {
                std::lock_guard<std::mutex> lk(mu_);
                if (last_error_.ok()) last_error_ = st;
                return st;
            }
        }
        if (kick_sync) sync_cv_.notify_one();
        return Status::OK();
    }

    // 统计快照：relaxed 读各计数器，允许轻微滞后（仅观测用，不参与判定）。
    WAL::WriteStats WAL::GetWriteStats() const noexcept { return GetWriteStats(false); }

    WAL::WriteStats WAL::GetWriteStats(bool quiescent_snapshot) const noexcept {
        // 预算刷盘模式下 SyncLoop 是独立的 WAL 指标生产者。它仍 joinable 时，
        // 不能因为 DB 前台 worker 已 join 就把 WAL 子字段伪标成静止快照；
        // DB 层非 WAL 计时器仍可由 GetStats(true) 独立取得静止快照。
        const bool wal_producers_quiescent = quiescent_snapshot && !sync_thread_.joinable();
        const auto snapshot_metrics = [wal_producers_quiescent](const auto& counter) {
            return wal_producers_quiescent ? counter.SnapshotQuiescent() : counter.Snapshot();
        };
        WriteStats stats;
        stats.mutex_wait_ns = mutex_wait_ns_.load(std::memory_order_relaxed);
        stats.queue_wait_ns = queue_wait_ns_.load(std::memory_order_relaxed);
        stats.ticket_wait_ns = ticket_wait_ns_.load(std::memory_order_relaxed);
        stats.cas_completion_wait_ns = cas_completion_wait_ns_.load(std::memory_order_relaxed);
        stats.append_io_ns = append_io_ns_.load(std::memory_order_relaxed);
        stats.flush_to_os_ns = flush_to_os_ns_.load(std::memory_order_relaxed);
        stats.sync_ns = sync_ns_.load(std::memory_order_relaxed);
        stats.sync_calls = sync_calls_.load(std::memory_order_relaxed);
        stats.append_io_calls = append_io_calls_.load(std::memory_order_relaxed);
        stats.flush_to_os_calls = flush_to_os_calls_.load(std::memory_order_relaxed);
        stats.encoding = snapshot_metrics(encoding_duration_);
        stats.group_commit_wait = snapshot_metrics(group_commit_wait_duration_);
        stats.metadata_commit = snapshot_metrics(metadata_commit_duration_);
        stats.cas_batch_wait = snapshot_metrics(cas_batch_wait_duration_);
        stats.cas_hole_wait = snapshot_metrics(cas_hole_wait_duration_);
        stats.cas_hole_wait_timeouts = cas_hole_wait_timeouts_.load(std::memory_order_relaxed);
        stats.cas_hole_wait_wakeups = cas_hole_wait_wakeups_.load(std::memory_order_relaxed);
        stats.cas_node_acquire = snapshot_metrics(cas_node_acquire_duration_);
        stats.cas_node_recycle = snapshot_metrics(cas_node_recycle_duration_);
        stats.cas_enqueue_reserve = snapshot_metrics(cas_enqueue_reserve_duration_);
        stats.cas_enqueue_link = snapshot_metrics(cas_enqueue_link_duration_);
        stats.cas_queue_drain = snapshot_metrics(cas_queue_drain_duration_);
        stats.cas_batch_assemble = snapshot_metrics(cas_batch_assemble_duration_);
        stats.io_mutex_wait = snapshot_metrics(io_mutex_wait_duration_);
        stats.batch_buffer_build = snapshot_metrics(batch_buffer_build_duration_);
        stats.prepare_write = snapshot_metrics(prepare_write_duration_);
        stats.durable_boundary = snapshot_metrics(durable_boundary_duration_);
        stats.cas_pool_hits = cas_pool_hits_.load(std::memory_order_relaxed);
        stats.cas_pool_misses = cas_pool_misses_.load(std::memory_order_relaxed);
        stats.cas_queue_reserve_retries = cas_queue_reserve_retries_.load(std::memory_order_relaxed);
        stats.cas_leader_contention = cas_leader_contention_.load(std::memory_order_relaxed);
        stats.cas_batch_adaptive_skips = cas_batch_adaptive_skips_.load(std::memory_order_relaxed);
        stats.cas_completion_spin_iterations = cas_completion_spin_iterations_.load(std::memory_order_relaxed);
        stats.cas_completion_yields = cas_completion_yields_.load(std::memory_order_relaxed);
        stats.batches = batches_.load(std::memory_order_relaxed);
        stats.records = records_.load(std::memory_order_relaxed);
        stats.segment_dirs = segment_dirs_.load(std::memory_order_relaxed);
        for (int i = 0; i < 9; ++i)
            stats.batch_size_hist[i] = batch_size_hist_[i].load(std::memory_order_relaxed);
        return stats;
    }

    void WAL::SetNextSequence(uint64_t sequence) {
        std::lock_guard lk(mu_);
        uint64_t cur = next_sequence_.load(std::memory_order_relaxed);
        while (cur < sequence &&
            !next_sequence_.compare_exchange_weak(cur, sequence, std::memory_order_relaxed)) {}
        // CAS 快速路径：同步已刷水位到 sequence-1，否则新 WAL 后台等旧 WAL 已刷 seq。
        if (sequence > 0) {
            uint64_t fs = cas_flushed_seq_.load(std::memory_order_relaxed);
            if (fs < sequence - 1)
                cas_flushed_seq_.store(sequence - 1, std::memory_order_release);
            // 带序号 tail：同步入队序号基线到 sequence-1（轮转后新 WAL 的实际
            // 起始序号；异步轮转窗口内写者已把 seq 发到 sealed_sequence）。
            if (cas_queue_.Seq() < sequence - 1)
                cas_queue_.SetBaseSeq(sequence - 1);
        }
    }

    // Q3 代际轮转（唯一退役入口）。旧对象从不复用：避免就地重置 MPSC 的
    // dummy/head/ref 链、票号水位和工作线程。next 由调用方（DB）在外部写路径
    // 锁之外预先创建并 MANIFEST kCreate（建新房不陪写者抢锁）；本入口在写路径
    // 锁内关闸排空、最终同步并深度校验，旧对象成功/失败后均 fail-closed。
    Status WAL::RetireGeneration(std::unique_ptr<WAL>* next,
        uint64_t* retired_generation) {
        if (!next || !retired_generation)
            return Status::InvalidArgument(
                "WAL retirement requires a replacement and retired-generation output");
        *retired_generation = 0;
        if (!*next)
            return Status::InvalidArgument(
                "WAL retirement requires a pre-created replacement generation");

        const uint64_t old_generation = metadata_callbacks_.generation;
        if (old_generation == 0 || !metadata_callbacks_.publish_segments ||
            !metadata_callbacks_.durable_boundary ||
            (metadata_callbacks_.reserve_boundary &&
                !metadata_callbacks_.wait_generation_drained) ||
            !IsGenerationPath(path_, old_generation))
            return Status::InvalidArgument(
                "WAL retirement requires a canonical MANIFEST-tracked generation path");

        if (!open_status_.ok()) return open_status_;
        {
            std::lock_guard<std::mutex> guard(mu_);
            if (!file_) return Status::IOError("cannot retire a WAL without an open file");
            if (stopped_)
                return Status(Code::kBusy, "WAL generation is already stopped");
        }
        const uint64_t previous_admission =
            writer_admission_state_.fetch_or(kWriterAdmissionClosed,
                std::memory_order_acq_rel);
        if ((previous_admission & kWriterAdmissionClosed) != 0)
            return Status(Code::kBusy, "WAL generation is already stopping/retiring");

        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait(lk, [this] {
            const bool queues_drained = !last_error_.ok() ||
                (pending_.empty() && active_buf_.empty() && pending_records_ == 0 &&
                    (tuning_.cas_leader ||
                        append_ticket_.load(std::memory_order_acquire) == next_ticket_));
            return (writer_admission_state_.load(std::memory_order_acquire) &
                    kWriterAdmissionCountMask) == 0 &&
                cas_writers_inflight_ == 0 && !leader_active_ && !gathering_ &&
                queues_drained;
        });

        // 排空后旧代际不再发号，取旧代际下一个待发序号作「序列不重叠」校验下界。
        const uint64_t old_next_sequence = tuning_.cas_leader
            ? cas_queue_.Seq() + 1
            : next_sequence_.load(std::memory_order_acquire);
        stopped_ = true;
        cv_.notify_all();
        lk.unlock();

        const auto fail_closed = [this](Status error) {
            std::lock_guard<std::mutex> guard(mu_);
            stopped_ = true;
            if (last_error_.ok())
                last_error_ = error.ok()
                    ? Status::IOError("WAL generation retirement failed") : error;
            cv_.notify_all();
            return last_error_;
        };

        // StopAndSync 会 join 预算模式工作线程并自行执行 FinalSync，
        // 严格模式/无后台线程的 WAL 也一样。
        Status st;
        try {
            st = StopAndSync();
        }
        catch (...) {
            return fail_closed(Status(Code::kIOError));
        }
        {
            std::lock_guard<std::mutex> guard(mu_);
            if (!st.ok() && last_error_.ok()) last_error_ = st;
            st = last_error_;
        }
        if (!st.ok()) return fail_closed(st);

        if (!ValidateReplacement(**next, old_generation, old_next_sequence))
            return fail_closed(Status::Corruption(
                "WAL generation retirement received an invalid replacement"));

        *retired_generation = old_generation;
        return Status::OK();
    }

    // Q3: 验证 next 是一个可接管的新代际——generation 严格递增、canonical 路径、
    // 空文件、配置一致、序列号不重叠（next_start >= old_next_sequence）。
    // 防御性双保险：调用方（DB）已通过 SetNextSequence 保证正确。
    bool WAL::ValidateReplacement(const WAL& next, uint64_t old_generation,
        uint64_t old_next_sequence) const {
        if (next.metadata_callbacks_.generation <= old_generation) return false;
        if (!IsGenerationPath(next.path_, next.metadata_callbacks_.generation)) return false;
        if (!next.metadata_callbacks_.publish_segments ||
            !next.metadata_callbacks_.durable_boundary) return false;
        // 允许既有独立/测试 WAL 继续使用同步 boundary callback；DB 生产路径
        // 的 worker-enabled generation 必须成对提供 reservation 与 drain fence。
        if (static_cast<bool>(next.metadata_callbacks_.reserve_boundary) !=
            static_cast<bool>(metadata_callbacks_.reserve_boundary)) return false;
        if (next.metadata_callbacks_.reserve_boundary &&
            !next.metadata_callbacks_.wait_generation_drained) return false;
        if (!next.OpenStatus().ok() || !next.file_) return false;
        if (next.path_ == path_ || next.stopped_) return false;
        if (next.segment_index_ != 0 || !next.segment_switch_) return false;
        if (next.file_->Size() != 0) return false;
        if (next.writer_admission_state_.load(std::memory_order_acquire) != 0) return false;
        if (next.sync_ != sync_ || next.budget_mode_ != budget_mode_) return false;
        if (next.tuning_.cas_leader != tuning_.cas_leader) return false;
        if (next.BytesWritten() != 0) return false;
        const uint64_t next_start = next.tuning_.cas_leader
            ? next.cas_queue_.Seq() + 1
            : next.next_sequence_.load(std::memory_order_acquire);
        if (next_start == 0 || next_start < old_next_sequence) return false;
        return true;
    }
} // namespace lsm
