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

#include <atomic>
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

            // 析构释放环资源（仅初始化成功时）。WR-D2：退出环之前必须
            // 排空在飞请求——thread_local 实例随线程退出销毁，若仍有在飞
            // I/O，内核会继续 DMA 写已释放的调用方缓冲。
            ~UringAsyncIO() override {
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
                if (reqs.empty()) return Status::OK();

#ifdef HAS_LIBURING
                // 首次 Submit 时初始化 io_uring；失败则永久标记不可用
                // 分支: 惰性初始化——避免不用异步读的进程白付建环成本；
                //   64 = SQ/CQ 深度（覆盖典型一批 SST 预取量，2 的幂是内核要求）。
                if (!ring_inited_ && !uring_failed_) {
                    int ret = io_uring_queue_init(64, &ring_, 0);
                    if (ret < 0) {
                        // 初始化失败（内核禁用/权限等）：只告警一次，本实例
                        // 永久走线程池回退，不再反复尝试。
                        std::fprintf(stderr,
                            "[io_uring] queue_init failed: %s, "
                            "using thread-pool fallback\n",
                            std::strerror(-ret));
                        uring_failed_ = true;
                    }
                    else {
                        std::fprintf(stderr, "[io_uring] initialized successfully\n");
                        ring_inited_ = true;
                    }
                }

                // 分支: 环可用 → io_uring 主路径；否则落到下方线程池回退。
                if (ring_inited_) {
                    // 上次失败若留下未提交 SQE，其缓冲已由调用方释放。
                    // 提交队列尾退回到内核已消费的位置，丢弃这些 SQE。
                    // 已进入内核的请求不在这个区间里，不受影响。
                    if (ring_.sq.ktail)
                        ring_.sq.sqe_tail = *ring_.sq.ktail;
                    // WR-D2：io_uring_submit 的返回值是"本次真正进入内核的
                    // SQE 数"，可能少于环内待提交数。必须按实际提交数记账，
                    // 否则未提交的 SQE 滞留环内，会与下一批的完成事件错位。
                    size_t inflight = 0;   // 已进内核、尚未收割的请求数
                    size_t queued = 0;     // 已填 SQE、尚未提交的数量
                    // 未提交 SQE 还没进内核，把提交尾拨回去即可丢弃，
                    // 不会触发 DMA。必须在返回前做完，否则下次 Submit 会提交它们。
                    auto drop_unsubmitted = [&]() noexcept {
                        if (ring_.sq.ktail)
                            ring_.sq.sqe_tail = *ring_.sq.ktail;
                        queued = 0;
                    };
                    // 提交环内全部待提交 SQE，按真实提交数推进 inflight。
                    // 提交数大于本批记账时，多出来的是不应存在的 SQE：计入在飞
                    // 并返回错误，迫使错误路径把它们收割掉，而不是让 queued 下溢。
                    auto flush_sq = [&]() -> int {
                        int ret = io_uring_submit(&ring_);
                        if (ret < 0) return ret;
                        const size_t submitted = static_cast<size_t>(ret);
                        inflight += submitted;
                        if (submitted > queued) {
                            queued = 0;
                            return -EIO;
                        }
                        queued -= submitted;
                        return ret;
                    };
                    auto fail_inflight = [&](Status st) -> Status {
                        drop_unsubmitted();
                        if (inflight != 0) DrainInflight(inflight);
                        inflight = 0;
                        return st;
                    };
                    // 循环: 逐笔取 SQE 填入读请求；遍历完本批即止。
                    for (auto& r : reqs) {
                        auto* sqe = io_uring_get_sqe(&ring_);
                        // 分支: SQ 环满 → 先把已填的先提交腾位，再取一次；
                        // 仍取不到说明批大小超出环容量，报错。
                        if (!sqe) {
                            if (flush_sq() < 0)
                                return fail_inflight(Status::IOError(
                                    "io_uring_submit failed"));
                            sqe = io_uring_get_sqe(&ring_);
                            if (!sqe)
                                return fail_inflight(Status::IOError("SQ ring full"));
                        }
                        // NativeHandle 里编码的是 fd（见 env_posix.cpp）。
                        int fd = static_cast<int>(
                            reinterpret_cast<intptr_t>(r.file->NativeHandle()));
                        // prep_read = 内核侧 pread：偏移随 SQE 携带，无共享指针。
                        io_uring_prep_read(sqe, fd, r.buf,
                            static_cast<unsigned>(r.len), r.offset);
                        sqe->user_data = r.user_data;   // 标签原样带回 CQE 供对账
                        ++queued;
                    }

                    // 一次系统调用提交整批（含上面腾位时未提交的余量）。
                    int ret = flush_sq();
                    if (ret < 0) {
                        // WR-D2：提交失败时可能已有请求在飞（含此前腾位提交
                        // 的部分）。先丢掉仍停在 SQ 上的 SQE，再收割全部在飞
                        // CQE，调用方才能安全释放缓冲。
                        return fail_inflight(Status::IOError(
                            std::string("io_uring_submit: ") + std::strerror(-ret)));
                    }
                    if (queued != 0) {
                        // 提交数与入队数不符属异常状态；同样先丢未提交再排空。
                        return fail_inflight(Status::IOError(
                            "io_uring_submit count mismatch"));
                    }

                    inflight_ = inflight;
                    mode_ = Mode::kUring;
                    return Status::OK();
                }
#endif

                // 回退：线程池并行 pread
                ThreadPoolFallback(reqs);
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
                completed->clear();
                statuses->clear();

                // 分支: 按 Submit 选定的模式收割；kIdle（无在飞批）则空手而归。
                if (mode_ == Mode::kUring) {
#ifdef HAS_LIBURING
                    // WR-D2：收割以"真实在飞数"为准而非调用方的 n——内核
                    // 可能短提交，多等会挂死、少等会漏收割导致缓冲提前释放。
                    const size_t target = inflight_;
                    size_t waited = 0;
                    // 循环: 从 CQ 环逐笔取完成事件直到收满在飞批；
                    // 完成顺序由内核决定，靠 user_data 对账而非下标。
                    while (waited < target) {
                        struct io_uring_cqe* cqe = nullptr;
                        int ret = io_uring_wait_cqe(&ring_, &cqe);
                        if (ret < 0) {
                            // 等待失败（如 EINTR）：剩余请求仍在飞，绝不能
                            // 直接返回让调用方释放缓冲。先排空全部在飞 CQE
                            // （失败则本实例永久回退），再上报错误。
                            DrainInflight(target - waited);
                            inflight_ = 0;
                            mode_ = Mode::kIdle;
                            return Status::IOError(
                                std::string("io_uring_wait_cqe: ") + std::strerror(-ret));
                        }
                        // 分支: CQE.res < 0 是 -errno（该笔读失败）；
                        // >= 0 为实际读到的字节数，按成功上报。
                        if (waited < n) {
                            if (cqe->res < 0) {
                                completed->push_back(cqe->user_data);
                                statuses->push_back(
                                    Status::IOError(std::string("async read: ") +
                                        std::strerror(-cqe->res)));
                            }
                            else {
                                completed->push_back(cqe->user_data);
                                statuses->push_back(Status::OK());
                            }
                        }
                        // 关键: cqe_seen 推进 CQ 头指针归还槽位，漏掉会积压环。
                        io_uring_cqe_seen(&ring_, cqe);
                        ++waited;
                    }
                    inflight_ = 0;
#endif
                }
                else if (mode_ == Mode::kFallback) {
                    // 回退模式：ThreadPoolFallback 已 join 全部线程，结果
                    // 现成，按下标拷贝前 min(n, 批大小) 笔即可。
                    unsigned cnt = std::min<unsigned>(
                        n, static_cast<unsigned>(fallback_statuses_.size()));
                    for (unsigned i = 0; i < cnt; ++i) {
                        completed->push_back(fallback_tags_[i]);
                        statuses->push_back(fallback_statuses_[i]);
                    }
                }

                mode_ = Mode::kIdle;   // 本批收割完毕，回到空闲态
                return Status::OK();
            }

        private:
            // 在飞批次模式：空闲 / io_uring / 线程池回退；Submit 设定，Wait 复位。
            enum class Mode { kIdle, kUring, kFallback };

#ifdef HAS_LIBURING
            // WR-D2：排空 count 笔在飞请求的完成事件。错误路径专用——
            // 只有收割完 CQE，内核才不会继续 DMA 写调用方即将释放的缓冲。
            // 等待持续失败（环已不可信）时永久标记回退：宁可放弃 io_uring，
            // 也不允许在飞请求悬空。析构前同样调用，保证环退出时无在飞 I/O。
            void DrainInflight(size_t count) noexcept {
                size_t drained = 0;
                int consecutive_failures = 0;
                while (drained < count) {
                    struct io_uring_cqe* cqe = nullptr;
                    int ret = io_uring_wait_cqe(&ring_, &cqe);
                    if (ret < 0) {
                        if (++consecutive_failures >= 64) {
                            // 环已不可信：永久回退线程池，避免后续批次错位。
                            uring_failed_ = true;
                            ring_inited_ = false;
                            io_uring_queue_exit(&ring_);
                            std::fprintf(stderr,
                                "[io_uring] drain failed (%s); permanent fallback\n",
                                std::strerror(-ret));
                            return;
                        }
                        continue;   // EINTR 等瞬时错误：重试收割
                    }
                    consecutive_failures = 0;
                    io_uring_cqe_seen(&ring_, cqe);
                    ++drained;
                }
            }
#endif

            // 功能: io_uring 不可用时的兜底——每请求一个线程并行 pread。
            // 线程池并行 pread：每个请求一个 std::thread
            // 对 OpenBatch 的 N 个请求，总耗时 ≈ 最慢的那个 pread
            // 注意: 各线程只写自己下标的 tags/statuses 槽位，无数据竞争；
            //   join 之后（happens-before）Wait 才能安全读结果。
            void ThreadPoolFallback(const std::vector<Request>& reqs) {
                // 进程级只告警一次（relaxed 足够：仅去重打印，无数据依赖）。
                static std::atomic<int> announced{ 0 };
                if (announced.exchange(1, std::memory_order_relaxed) == 0) {
                    std::fprintf(stderr, "[io_uring] thread-pool fallback, %zu reqs\n",
                        reqs.size());
                }

                fallback_tags_.assign(reqs.size(), 0);
                fallback_statuses_.assign(reqs.size(), Status::OK());

                // 单笔请求的同步执行体：线程内与内联回退共用，写各自槽位。
                auto run_one = [this, &reqs](size_t i) {
                    Slice result;
                    Status st = reqs[i].file->Read(
                        reqs[i].offset, reqs[i].len, &result,
                        static_cast<char*>(reqs[i].buf));
                    fallback_tags_[i] = reqs[i].user_data;
                    fallback_statuses_[i] = st;
                };

                std::vector<std::thread> threads;
                threads.reserve(reqs.size());
                // WR-D3：线程资源耗尽时 emplace_back 会抛异常；若放任逃逸，
                // 已创建的 joinable std::thread 析构即 std::terminate。这里
                // 捕获后把剩余请求全部内联执行（与 compaction worker 创建
                // 失败回退 inline 的既有模式一致），保证每笔都有结果。
                size_t spawned = 0;
                try {
                    // 循环: 每笔请求起一个线程执行同步 Read（内部 pread）；
                    // 各线程写入互不重叠的数组槽位。
                    for (size_t i = 0; i < reqs.size(); ++i) {
                        threads.emplace_back(run_one, i);
                        ++spawned;
                    }
                }
                catch (...) {
                    for (size_t i = spawned; i < reqs.size(); ++i) run_one(i);
                }
                // 循环: join 全部线程——Submit 返回时结果已就绪（同步式回退）。
                for (auto& t : threads) t.join();
            }

#ifdef HAS_LIBURING
            struct io_uring ring_ {};       // SQ/CQ 环句柄；仅本线程访问
            bool ring_inited_ = false;      // 环已初始化成功；仅本线程访问
            bool uring_failed_ = false;     // 初始化失败过→本实例永久走回退
            size_t inflight_ = 0;           // 已进内核未收割的请求数；仅本线程访问
#endif
            Mode                  mode_ = Mode::kIdle;  // 当前批次模式；仅本线程访问
            std::vector<uint64_t> fallback_tags_;       // 回退模式各笔标签；下标=提交序号
            std::vector<Status>   fallback_statuses_;   // 回退模式各笔结果；join 后读取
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