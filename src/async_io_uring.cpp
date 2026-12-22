// ============================================================================
// 文件: src/async_io_uring.cpp
// 模块: 平台层（AsyncIOBackend 的 Linux 实现）
// 职责: 用 io_uring 实现批量异步读，供 SST 预取/compaction 流水线重叠 I/O。
//
// 主路径：io_uring（需要 liburing + 内核 5.10+）
// 回退：线程池并行 pread（io_uring 被云厂商禁用或初始化失败时）
//
// 原理: io_uring 是一对内核/用户态共享内存环——SQ（提交队列）放读请求
//   SQE，CQ（完成队列）收结果 CQE；一次 io_uring_submit 系统调用提交
//   整批，收割时从 CQ 无锁取结果，把 N 次同步 pread 的系统调用摊薄。
//   本实现按普通 fd 逐请求 prep_read；注册文件/注册缓冲
//   （io_uring_register_files/buffers，省每次 fd 引用计数）是后续扩展点。
//
// io_uring 被禁用的常见原因：
//   - /proc/sys/kernel/io_uring_disabled == 2（部分云实例默认配置）
//   - 旧内核（< 5.1）
//   - 容器权限限制
//
// 即使走线程池 fallback，15 个 SST 的并行 pread 仍比串行快 3-5×。
// 注意事项: HAS_LIBURING 由 CMake 探测定义（平台判断收敛在 port/CMake）；
//   实例 thread_local 使用，内部状态无锁；buf/文件须存活到 Wait 之后。
//   WR-D2：Submit/Wait 的任何失败路径都先丢掉尚未进入内核的 SQE，再排空
//   全部在飞 CQE，然后才返回。未提交的 SQE 仍指向调用方缓冲；若留在环上，
//   下一次 io_uring_submit 会把它们交进内核，向已经释放的内存做 DMA。
//   提交数按 io_uring_submit 真实返回值记账，收割以在飞数为准。
// ============================================================================

#include "lsm/async_io.h"
#include "lsm/util/thread_pool.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <climits>
#include <chrono>
#include <memory>
#include <mutex>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>

#ifdef HAS_LIBURING
#include <liburing.h>
#endif

namespace lsm {

    namespace {

        // io_uring 异步读后端（thread_local 使用，内部不加锁）。
        class UringAsyncIO : public AsyncIOBackend {
        public:
            UringAsyncIO() = default;

            // 析构前等待 fallback worker 完成；ring 路径则必须收割所有 CQE。
            // 成员销毁时不会再有后台任务引用本对象的状态数组。
            ~UringAsyncIO() override {
                if (mode_ == Mode::kFallback)
                    WaitFallbackTasks();
#ifdef HAS_LIBURING
                if (ring_inited_) {
                    if (inflight_ != 0) DrainInflight(inflight_);
                    io_uring_queue_exit(&ring_);
                }
#endif
            }

            // 功能: 批量提交读请求。uring 路径入 SQ 环一次提交；否则线程池 pread。
            // 原理: SQE 携带 fd/偏移/缓冲，内核直接从共享环取请求执行，
            //   整批只花一次 io_uring_submit 系统调用。
            // 参数: reqs 本批请求（buf/文件须存活到 Wait 后）。返回: 提交结果。
            // 线程安全: 实例 thread_local；同线程 Submit/Wait 须串行。
            Status Submit(const std::vector<Request>& reqs) override {
                if (mode_ != Mode::kIdle)
                    return Status(Code::kBusy, "async I/O batch already submitted");
                if (reqs.empty()) return Status::OK();

                for (const auto& request : reqs) {
                    if (!request.file || !request.buf || request.len == 0)
                        return Status::InvalidArgument("invalid async I/O request");
                }
#ifdef HAS_LIBURING
                bool can_use_uring = true;
                for (const auto& request : reqs) {
                    void* native = request.file->NativeHandle();
                    const auto raw = reinterpret_cast<intptr_t>(native);
                    if (!native || raw < 0 || request.len > UINT_MAX) {
                        can_use_uring = false;
                        break;
                    }
                }
                if (can_use_uring && !ring_inited_ && !uring_failed_) {
                    const int ret = io_uring_queue_init(64, &ring_, 0);
                    if (ret < 0) {
                        std::fprintf(stderr,
                            "[io_uring] queue_init failed: %s, using bounded fallback pool\n",
                            std::strerror(-ret));
                        uring_failed_ = true;
                    } else {
                        std::fprintf(stderr, "[io_uring] initialized successfully\n");
                        ring_inited_ = true;
                    }
                }
                if (can_use_uring && ring_inited_) {
                    try {
                        uring_tags_.resize(reqs.size());
                        uring_expected_bytes_.resize(reqs.size());
                    } catch (...) {
                        return Status(Code::kIOError);
                    }
                    for (size_t i = 0; i < reqs.size(); ++i) {
                        uring_tags_[i] = reqs[i].user_data;
                        uring_expected_bytes_[i] = reqs[i].len;
                    }
                    if (ring_.sq.ktail)
                        ring_.sq.sqe_tail = *ring_.sq.ktail;
                    size_t inflight = 0, queued = 0;
                    auto drop_unsubmitted = [&]() noexcept {
                        if (ring_.sq.ktail) ring_.sq.sqe_tail = *ring_.sq.ktail;
                        queued = 0;
                    };
                    auto flush_sq = [&]() -> int {
                        const int ret = io_uring_submit(&ring_);
                        if (ret < 0) return ret;
                        const size_t submitted = static_cast<size_t>(ret);
                        inflight += submitted;
                        if (submitted > queued) { queued = 0; return -EIO; }
                        queued -= submitted;
                        return ret;
                    };
                    auto fail_inflight = [&](Status status) -> Status {
                        drop_unsubmitted();
                        if (inflight != 0) DrainInflight(inflight);
                        return status;
                    };
                    for (size_t i = 0; i < reqs.size(); ++i) {
                        auto* sqe = io_uring_get_sqe(&ring_);
                        if (!sqe) {
                            if (flush_sq() < 0)
                                return fail_inflight(Status(Code::kIOError));
                            sqe = io_uring_get_sqe(&ring_);
                            if (!sqe) return fail_inflight(Status(Code::kIOError));
                        }
                        const int fd = static_cast<int>(
                            reinterpret_cast<intptr_t>(reqs[i].file->NativeHandle()));
                        io_uring_prep_read(sqe, fd, reqs[i].buf,
                            static_cast<unsigned>(reqs[i].len), reqs[i].offset);
                        sqe->user_data = static_cast<uint64_t>(i);
                        ++queued;
                    }
                    const int ret = flush_sq();
                    if (ret < 0 || queued != 0)
                        return fail_inflight(Status(Code::kIOError));
                    inflight_ = inflight;
                    mode_ = Mode::kUring;
                    return Status::OK();
                }
#endif
                const Status fallback = ThreadPoolFallback(reqs);
                if (!fallback.ok()) return fallback;
                mode_ = Mode::kFallback;
                return Status::OK();
            }

            // 功能: 收割 n 笔完成结果（uring 按完成顺序，回退按提交顺序）。
            // 参数: n 期望收割笔数；completed/statuses 输出标签与结果，下标对应。
            // 返回: 收割操作本身状态；单笔读错误体现在 statuses 元素。
            // 线程安全: 同 Submit（thread_local + 调用方串行）。
            Status Wait(unsigned n,
                std::vector<uint64_t>* completed,
                std::vector<Status>* statuses) override {
                if (completed) completed->clear();
                if (statuses) statuses->clear();
                if (mode_ == Mode::kIdle) {
                    if (!completed || !statuses)
                        return Status::InvalidArgument("null async I/O result vector");
                    return Status::OK();
                }
                if (!completed || !statuses) {
                    if (mode_ == Mode::kUring) {
#ifdef HAS_LIBURING
                        const size_t target = inflight_;
                        if (target != 0) DrainInflight(target);
                        inflight_ = 0;
#endif
                    } else WaitFallbackTasks();
                    mode_ = Mode::kIdle;
                    return Status::InvalidArgument("null async I/O result vector");
                }
                if (mode_ == Mode::kUring) {
#ifdef HAS_LIBURING
                    const size_t target = inflight_;
                    bool collect_results = true;
                    try {
                        completed->reserve(target);
                        statuses->reserve(target);
                    } catch (...) { collect_results = false; }
                    if (!collect_results) {
                        if (target != 0) DrainInflight(target);
                        inflight_ = 0;
                        mode_ = Mode::kIdle;
                        return Status(Code::kIOError);
                    }
                    size_t waited = 0;
                    while (waited < target) {
                        struct io_uring_cqe* cqe = nullptr;
                        const int ret = io_uring_wait_cqe(&ring_, &cqe);
                        if (ret < 0) {
                            if (target > waited) DrainInflight(target - waited);
                            inflight_ = 0;
                            mode_ = Mode::kIdle;
                            return Status(Code::kIOError);
                        }
                        const uint64_t raw_index = cqe->user_data;
                        const int result = cqe->res;
                        io_uring_cqe_seen(&ring_, cqe);
                        ++waited;
                        try {
                            if (raw_index >= uring_tags_.size()) {
                                collect_results = false;
                            } else {
                                const size_t index = static_cast<size_t>(raw_index);
                                completed->push_back(uring_tags_[index]);
                                if (result < 0 ||
                                    static_cast<size_t>(result) != uring_expected_bytes_[index]) {
                                    statuses->push_back(Status::IOError(
                                        result < 0 ? "asynchronous read failed"
                                                   : "short asynchronous read"));
                                } else {
                                    statuses->push_back(Status::OK());
                                }
                            }
                        } catch (...) { collect_results = false; }
                        if (!collect_results) {
                            completed->clear();
                            statuses->clear();
                            if (target > waited) DrainInflight(target - waited);
                            inflight_ = 0;
                            mode_ = Mode::kIdle;
                            return Status(Code::kIOError);
                        }
                    }
                    inflight_ = 0;
                    mode_ = Mode::kIdle;
                    if (n != target)
                        return Status::InvalidArgument(
                            "io_uring wait count differs from submitted batch");
                    return Status::OK();
#else
                    mode_ = Mode::kIdle;
                    return Status(Code::kIOError);
#endif
                }

                WaitFallbackTasks();
                bool collect_results = true;
                try {
                    completed->reserve(fallback_tags_.size());
                    statuses->reserve(fallback_statuses_.size());
                    for (size_t i = 0; i < fallback_tags_.size(); ++i) {
                        completed->push_back(fallback_tags_[i]);
                        statuses->push_back(fallback_statuses_[i]);
                    }
                } catch (...) {
                    collect_results = false;
                    completed->clear();
                    statuses->clear();
                }
                const bool count_matches = n == fallback_tags_.size();
                mode_ = Mode::kIdle;
                fallback_requests_.clear();
                fallback_tags_.clear();
                fallback_statuses_.clear();
                if (!count_matches)
                    return Status::InvalidArgument(
                        "fallback wait count differs from submitted batch");
                return collect_results ? Status::OK() : Status(Code::kIOError);
            }

        private:
            // 在飞批次模式：空闲 / io_uring / 线程池回退；Submit 设定，Wait 复位。
            enum class Mode { kIdle, kUring, kFallback };

#ifdef HAS_LIBURING
            // WR-D2：排空 count 笔在飞请求的完成事件。只有收割完 CQE，
            // 内核才不会继续访问调用方即将释放的缓冲。
            // CQ 等待错误先重试；即使错误持续，也不能提前 queue_exit 并把
            // 用户缓冲视为安全。此处宁可停留在排空点，也不允许潜在 UAF。
            void DrainInflight(size_t count) noexcept {
                size_t drained = 0;
                unsigned consecutive_failures = 0;
                bool reported = false;
                while (drained < count) {
                    struct io_uring_cqe* cqe = nullptr;
                    const int ret = io_uring_wait_cqe(&ring_, &cqe);
                    if (ret < 0) {
                        if (consecutive_failures < 64) ++consecutive_failures;
                        if (consecutive_failures == 64 && !reported) {
                            std::fprintf(stderr,
                                "[io_uring] repeated CQ wait errors (%d); "
                                "still draining to protect caller buffers\n", -ret);
                            reported = true;
                        }
                        if (consecutive_failures >= 64)
                            std::this_thread::sleep_for(std::chrono::milliseconds(1));
                        else
                            std::this_thread::yield();
                        continue;
                    }
                    consecutive_failures = 0;
                    io_uring_cqe_seen(&ring_, cqe);
                    ++drained;
                }
            }
#endif

            // 功能: io_uring 不可用时的兜底——固定数量 worker 并行 pread。
            // Submit 仅把请求放入持久线程池，不在提交线程里创建/等待子线程；
            // Wait 通过剩余任务计数收敛批次，并确保所有 worker 都不再访问缓冲。
            Status ThreadPoolFallback(const std::vector<Request>& reqs) {
                static std::atomic<int> announced{ 0 };
                if (announced.exchange(1, std::memory_order_relaxed) == 0)
                    std::fprintf(stderr, "[io_uring] using bounded persistent fallback pool\n");
                try {
                    if (!fallback_pool_) {
                        const unsigned hw = std::thread::hardware_concurrency();
                        const int workers = static_cast<int>(
                            std::max(1u, std::min(4u, hw == 0 ? 2u : hw)));
                        fallback_pool_ = std::make_unique<util::ThreadPool>(
                            workers, "async-io-fallback", false);
                    }
                    fallback_requests_ = reqs;
                    fallback_tags_.resize(reqs.size());
                    fallback_statuses_.assign(reqs.size(), Status::OK());
                } catch (...) {
                    return Status(Code::kIOError);
                }
                for (size_t i = 0; i < reqs.size(); ++i)
                    fallback_tags_[i] = reqs[i].user_data;
                {
                    std::lock_guard<std::mutex> lk(fallback_mutex_);
                    fallback_remaining_ = reqs.size();
                }
                for (size_t i = 0; i < reqs.size(); ++i) {
                    try {
                        if (!fallback_pool_->Submit([this, i] { RunFallbackOne(i); }))
                            RunFallbackOne(i);
                    } catch (...) {
                        for (size_t j = i; j < reqs.size(); ++j)
                            RunFallbackOne(j);
                        break;
                    }
                }
                return Status::OK();
            }

            void RunFallbackOne(size_t index) noexcept {
                Status status;
                try {
                    const auto& request = fallback_requests_[index];
                    Slice result;
                    status = request.file->Read(request.offset, request.len, &result,
                        static_cast<char*>(request.buf));
                    if (status.ok() && result.size() != request.len)
                        status = Status::IOError("short asynchronous read");
                } catch (...) {
                    status = Status(Code::kIOError);
                }
                fallback_statuses_[index] = std::move(status);
                {
                    std::lock_guard<std::mutex> lk(fallback_mutex_);
                    if (fallback_remaining_ != 0) --fallback_remaining_;
                }
                fallback_cv_.notify_all();
            }

            void WaitFallbackTasks() noexcept {
                std::unique_lock<std::mutex> lk(fallback_mutex_);
                fallback_cv_.wait(lk, [this] { return fallback_remaining_ == 0; });
            }

#ifdef HAS_LIBURING
            struct io_uring ring_ {};       // SQ/CQ 环句柄；仅本线程访问
            bool ring_inited_ = false;      // 环已初始化成功；仅本线程访问
            bool uring_failed_ = false;     // 初始化失败过→本实例永久走回退
            size_t inflight_ = 0;
            std::vector<uint64_t> uring_tags_;
            std::vector<size_t> uring_expected_bytes_;
#endif
            Mode mode_ = Mode::kIdle;
            std::vector<Request> fallback_requests_;
            std::vector<uint64_t> fallback_tags_;
            std::vector<Status> fallback_statuses_;
            std::mutex fallback_mutex_;
            std::condition_variable fallback_cv_;
            size_t fallback_remaining_ = 0;
            // Last member: joins workers before the state they reference is destroyed.
            std::unique_ptr<util::ThreadPool> fallback_pool_;
        };

    } // namespace

    // ★ 必须是 thread_local，不能是进程级单例。
    //
    // UringAsyncIO 的 ring_ / mode_ / fallback_tags_ / fallback_statuses_ 全部
    // 无锁保护：Submit 写 mode_，Wait 读 mode_ 并在结尾置回 kIdle。两个线程交错
    // 调用会读到对方的完成状态。与 src/async_io_win.cpp 的 thread_local 语义对齐。
    //
    // 每个调用线程各自持有一个 ring（或 fallback 状态），因此提高 flush /
    // compaction 并行度不会引入 I/O 状态错乱。
    AsyncIOBackend* AsyncIOBackend::Default() {
        static thread_local UringAsyncIO backend;
        return &backend;
    }

} // namespace lsm