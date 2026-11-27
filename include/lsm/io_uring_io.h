#pragma once
// ============================================================================
// Linux 专用的 DirectIO / io_uring 辅助工具（可选组件，主框架不依赖）
//
// ★ 可移植性：本头文件只在 Linux 上有内容。Windows / macOS 下整体为空，
//   避免 <fcntl.h> / <unistd.h> / <liburing.h> 污染跨平台编译单元。
//
// ★ 主框架的异步 I/O 走 lsm/async_io.h 的 AsyncIOBackend 抽象
//   （src/async_io_uring.cpp / src/async_io_win.cpp）。这里不再重复实现
//   批量读文件，避免两套语义分叉。
//
// ★ 错误处理：一律返回 Status 或负错误码，不抛异常。
// ============================================================================
#include "lsm/status.h"

#if defined(__linux__)

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#ifdef HAS_LIBURING
#include <liburing.h>
#endif

namespace lsm {

    // Linux 文件描述符工具：可选 O_DIRECT 打开 + 位置读写（pread/pwrite）。
    // 全部静态方法、无状态；同一 fd 的 pread/pwrite 内核保证偏移原子，
    // 可多线程并发（这也是无锁读路径的平台基础）。
    class DirectIO {
    public:
        // 功能: 打开/创建可读写文件。
        // 参数: path 路径；direct=true 加 O_DIRECT 绕过页缓存（缓冲/偏移
        //   须按设备块对齐，调用方负责）。
        // 成功返回 fd；失败返回 -errno（调用方用 strerror(-ret) 解释）。
        static int Open(const std::string& path, bool direct = false) {
            int flags = O_RDWR | O_CREAT;
            if (direct) flags |= O_DIRECT;
            int fd = ::open(path.c_str(), flags, 0644);
            return fd < 0 ? -errno : fd;
        }

        // 只读打开已存在文件。成功返回 fd；失败返回 -errno。
        static int OpenRead(const std::string& path) {
            int fd = ::open(path.c_str(), O_RDONLY);
            return fd < 0 ? -errno : fd;
        }

        // 功能: 从偏移 off 读至多 n 字节（不移动文件游标）。
        // 原理: EINTR 重试循环——信号中断不是错误，重发即可；
        //   返回实际字节数（可能短读），<0 时为 -errno 语义的系统错误码。
        static ssize_t PRead(int fd, void* buf, size_t n, off_t off) {
            ssize_t r;
            do { r = ::pread(fd, buf, n, off); } while (r < 0 && errno == EINTR);
            return r;
        }

        // 功能: 向偏移 off 写至多 n 字节（不移动文件游标）；EINTR 重试同上。
        // 返回实际写入字节数（可能短写，调用方需续写）；<0 为错误。
        static ssize_t PWrite(int fd, const void* buf, size_t n, off_t off) {
            ssize_t r;
            do { r = ::pwrite(fd, buf, n, off); } while (r < 0 && errno == EINTR);
            return r;
        }

        // 关闭 fd；负值（错误码）安全忽略。
        static void Close(int fd) noexcept {
            if (fd >= 0) ::close(fd);
        }
    };

#ifdef HAS_LIBURING

    // 用法：IoUring ring; Status st = ring.Init(64); if (!st.ok()) 降级到 pread。
    // 构造不抛异常，初始化失败通过 Init 的返回值上报。
    // io_uring 轻量 RAII 封装：提交队列（SQ）入队 → Submit 下发 →
    // WaitN 收割完成队列（CQ）。内核与用户态共享环形队列，批量 I/O
    // 只需极少系统调用，是 Linux 高吞吐异步路径的基础。
    // 线程安全: 单实例须由调用方串行化（liburing 环本身非线程安全）。
    class IoUring {
    public:
        IoUring() = default;                                    // 未初始化；须显式 Init
        explicit IoUring(unsigned entries) { (void)Init(entries); }  // 便捷构造：失败静默，用 valid() 检查
        ~IoUring() { if (valid_) io_uring_queue_exit(&ring_); }   // 释放内核环形队列资源

        IoUring(const IoUring&) = delete;             // 禁拷贝：独占内核队列句柄
        IoUring& operator=(const IoUring&) = delete;

        // 功能: 初始化深度为 entries 的提交/完成队列（幂等，已初始化直接 OK）。
        // 参数: entries 队列深度（同时在途请求上限），默认 64。
        // 返回: OK 或 IOError（内核不支持/资源不足时，调用方应降级 pread）。
        Status Init(unsigned entries = 64) {
            if (valid_) return Status::OK();
            int ret = io_uring_queue_init(entries, &ring_, 0);
            if (ret < 0)
                return Status::IOError(std::string("io_uring_queue_init: ") +
                    std::strerror(-ret));
            entries_ = entries;
            valid_ = true;
            return Status::OK();
        }

        bool valid() const noexcept { return valid_; }  // 是否已成功初始化

        // 功能: 向提交队列排入一笔读（仅入队，未下发；须随后 Submit）。
        // 参数: fd 目标文件；buf/n 接收缓冲与字节数；off 文件偏移；
        //   tag 调用方标签，完成时原样返回。
        // 返回: OK；未初始化或 SQ 满返回 IOError（SQ 满可先 Submit 腾位）。
        // 注意: buf 须存活到对应完成事件收割之后。
        Status PrepRead(int fd, void* buf, unsigned n, off_t off, uint64_t tag) {
            if (!valid_) return Status::IOError("io_uring not initialized");
            auto* sqe = io_uring_get_sqe(&ring_);
            if (!sqe) return Status::IOError("io_uring submission queue full");
            io_uring_prep_read(sqe, fd, buf, n, off);
            sqe->user_data = tag;
            return Status::OK();
        }

        // 功能: 排入一笔写；参数/返回/注意事项同 PrepRead。
        Status PrepWrite(int fd, const void* buf, unsigned n, off_t off, uint64_t tag) {
            if (!valid_) return Status::IOError("io_uring not initialized");
            auto* sqe = io_uring_get_sqe(&ring_);
            if (!sqe) return Status::IOError("io_uring submission queue full");
            io_uring_prep_write(sqe, fd, buf, n, off);
            sqe->user_data = tag;
            return Status::OK();
        }

        // 功能: 一次系统调用把 SQ 中已排入的请求全部下发给内核。
        // 参数: submitted 非空时写出实际提交笔数。返回: OK 或 IOError。
        Status Submit(int* submitted) {
            if (!valid_) return Status::IOError("io_uring not initialized");
            int n = io_uring_submit(&ring_);
            if (n < 0)
                return Status::IOError(std::string("io_uring_submit: ") +
                    std::strerror(-n));
            if (submitted) *submitted = n;
            return Status::OK();
        }

        // 单笔完成事件：result 为读写字节数或负错误码；tag 即 Prep 时的标签。
        struct Completion {
            int      result;
            uint64_t tag;
        };

        // 功能: 阻塞收割 n 笔完成事件（不足则等内核完成）。
        // 参数: n 期望笔数；out 输出完成数组（先清空）。
        // 返回: OK 或 IOError/InvalidArgument；中途失败时 out 含已收割部分。
        // 注意: 每笔收割后必须 io_uring_cqe_seen 归还 CQ 槽位，否则环溢出。
        Status WaitN(unsigned n, std::vector<Completion>* out) {
            if (!valid_) return Status::IOError("io_uring not initialized");
            if (!out) return Status::InvalidArgument("null completion output");
            out->clear();
            out->reserve(n);
            // 收割循环：逐笔等待 CQE，记录结果与标签后释放槽位。
            for (unsigned i = 0; i < n; ++i) {
                struct io_uring_cqe* cqe = nullptr;
                int ret = io_uring_wait_cqe(&ring_, &cqe);
                if (ret < 0)
                    return Status::IOError(std::string("io_uring_wait_cqe: ") +
                        std::strerror(-ret));
                out->push_back({ cqe->res, cqe->user_data });
                io_uring_cqe_seen(&ring_, cqe);
            }
            return Status::OK();
        }

    private:
        struct io_uring ring_{};          // liburing 环句柄（SQ/CQ 共享内存）；仅本对象线程访问
        unsigned        entries_ = 0;     // 队列深度（在途请求上限）
        bool            valid_ = false;   // Init 是否成功；false 时所有操作返回 IOError
    };

#endif  // HAS_LIBURING

} // namespace lsm

#endif  // __linux__