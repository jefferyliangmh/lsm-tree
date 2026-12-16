// ============================================================================
// 文件: src/env_win.cpp
// 模块: 平台层（FileSystem 的 Windows 实现）
// 职责: 用 Win32 API 实现 env.h 抽象的文件读写/目录/进程锁原语，业务层不感知平台。
//
// 关键实现要点：
//   - CreateFileW + ReadFile/WriteFile + OVERLAPPED（等价 POSIX pread/pwrite）
//   - Sync 用 FlushFileBuffers
//   - RenameFile 用 MoveFileExW(MOVEFILE_WRITE_THROUGH)；文件源另加
//     MOVEFILE_REPLACE_EXISTING（目录源不支持该标志，见 CP-02 注释）
//   - SyncDir 尝试 FILE_FLAG_BACKUP_SEMANTICS + FlushFileBuffers；底层明确报告
//     ERROR_INVALID_FUNCTION / ERROR_NOT_SUPPORTED 时 best-effort 放行，不能等同 POSIX fsync(dirfd)
//
// 性能相关: LSM_WIN_LOCKFREE_READ=1 时读路径去锁（OVERLAPPED 等价 pread），
//   实测读吞吐 +14.8%（P1 5.1）；Flush 为无操作，避免 FlushFileBuffers 风暴。
// 注意事项: 平台判断只允许出现在 port/port.h 与 CMakeLists.txt，本文件由
//   CMake 按平台选择编译，业务代码不写 #ifdef _WIN32；持久化必须走 Sync()。
//
// ★ 命名空间布局（关键）：
//   1. lsm::port::{Utf8ToWide, WideToUtf8, PhysicalMemoryBytes}   外部链接，供其他 TU 使用
//   2. lsm::(匿名)::{WinFileSystem, ...}     内部链接，仅本 TU 使用
//   如果把 port 命名空间嵌进匿名命名空间，Utf8ToWide 会变成内部链接，
//   导致链接其他 .exe 时报 LNK2019。
// ============================================================================

#include "lsm/env.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cwchar>
#include <limits>
#include <mutex>
#include <windows.h>

// Windows.h 把 DeleteFile 定义为宏（→ DeleteFileA/W），
// 不 #undef 会让类方法 Status DeleteFile(...) 被宏替换，丢失 override
#ifdef DeleteFile
#undef DeleteFile
#endif
// CopyFile 同理（→ CopyFileA/W）；B.4 新增的 FileSystem::CopyFile 方法名
// 会被宏展开破坏，实现里调用 Win32 API 一律用显式 ::CopyFileW。
#ifdef CopyFile
#undef CopyFile
#endif

#include "port/port.h"

namespace lsm {

    // ============================================================================
    // UTF-8 ↔ UTF-16 转换：★ 必须放在匿名命名空间外，产生外部链接
    //
    // port_win.h 声明的是 lsm::port::Utf8ToWide（外部链接）。
    // 若定义在匿名命名空间内，链接器找不到该符号 → LNK2019。
    // ============================================================================
    namespace port {

        // 功能: UTF-8 路径转 UTF-16（Win32 W 系列 API 只接受宽字符）。
        // 原理: 两遍 MultiByteToWideChar——第一遍传空缓冲查询所需长度，
        //   第二遍按精确长度转换，避免猜测缓冲大小或截断。
        // 参数: utf8 UTF-8 编码的路径/文件名。返回: 宽字符串；空串或非法编码返回空。
        // 线程安全: 纯函数，可并发。
        // 注意: 转换失败返回空串，后续 CreateFileW 会因空路径报错而非崩溃。
        std::wstring Utf8ToWide(const std::string& utf8) {
            if (utf8.empty()) return {};
            int wlen = ::MultiByteToWideChar(CP_UTF8, 0, utf8.data(),
                static_cast<int>(utf8.size()),
                nullptr, 0);
            // 分支: 长度查询失败（非法 UTF-8 序列等）→ 返回空串交由上层报错。
            if (wlen <= 0) return {};
            std::wstring wide(static_cast<size_t>(wlen), L'\0');
            ::MultiByteToWideChar(CP_UTF8, 0, utf8.data(),
                static_cast<int>(utf8.size()),
                wide.data(), wlen);
            return wide;
        }

        // 功能: UTF-16 转回 UTF-8（目录枚举结果回传给业务层用）。
        // 原理: 与 Utf8ToWide 对称的两遍查询+转换；末尾两个 nullptr 表示
        //   不使用默认字符替换、也不关心是否发生了替换。
        // 参数: wide UTF-16 字符串。返回: UTF-8 字符串；空串或转换失败返回空。
        // 线程安全: 纯函数，可并发。
        std::string WideToUtf8(const std::wstring& wide) {
            if (wide.empty()) return {};
            int len = ::WideCharToMultiByte(CP_UTF8, 0, wide.data(),
                static_cast<int>(wide.size()),
                nullptr, 0, nullptr, nullptr);
            // 分支: 长度查询失败 → 返回空串。
            if (len <= 0) return {};
            std::string utf8(static_cast<size_t>(len), '\0');
            ::WideCharToMultiByte(CP_UTF8, 0, wide.data(),
                static_cast<int>(wide.size()),
                utf8.data(), len, nullptr, nullptr);
            return utf8;
        }

        // 功能: 查询物理内存总量（字节），供调参工具按内存规模定 cache 容量。
        // 原理: GlobalMemoryStatusEx 一次系统调用取 ullTotalPhys；
        //   dwLength 必须先置为结构体大小（API 契约，否则调用失败）。
        // 返回: 总字节数；查询失败返回 0（调用方自行回退默认容量）。
        // 线程安全: 纯查询，可并发。
        uint64_t PhysicalMemoryBytes() {
            MEMORYSTATUSEX ms{};
            ms.dwLength = sizeof(ms);
            // 分支: API 失败（极罕见）→ 返回 0，不抛异常。
            if (!::GlobalMemoryStatusEx(&ms)) return 0;
            return static_cast<uint64_t>(ms.ullTotalPhys);
        }

    } // namespace port

    // ============================================================================
    // 内部实现（匿名命名空间，内部链接）
    // ============================================================================
    namespace {

        // 功能: 把最近一次 Win32 错误码格式化为 "前缀: 系统错误描述" 字符串。
        // 原理: FormatMessageA 取系统错误文本；IGNORE_INSERTS 忽略文本中的
        //   %1 占位符（无插入参数时避免格式化失败）。
        // 参数: prefix 出错的操作名。返回: 可直接放进 Status::IOError 的消息。
        // 线程安全: GetLastError 是线程局部的，可并发；须在失败调用后立即使用，
        //   中途插入其他 Win32 调用会覆盖错误码（见各处 SetLastError 恢复手法）。
        std::string WinErrorMsg(const std::string& prefix) {
            DWORD err = ::GetLastError();
            char buf[256] = {};
            ::FormatMessageA(FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
                nullptr, err, 0, buf, sizeof(buf) - 1, nullptr);
            std::string msg(prefix);
            msg += ": ";
            msg += buf;
            // 循环: 去掉系统消息末尾的 CR/LF，保证日志单行；串空或无换行即止。
            while (!msg.empty() && (msg.back() == '\n' || msg.back() == '\r'))
                msg.pop_back();
            return msg;
        }

        // ============================================================================
        // WinWritableFile：顺序写文件封装（WAL/SST/MANIFEST 共用）。
        // 内部维护逻辑追加位置 offset_；mu_ 串行化「定位+写入」复合操作，
        // 因为同步 WriteFile 依赖 SetFilePointerEx 设置的共享文件指针。
        // ============================================================================
        class WinWritableFile : public WritableFile {
        public:
            // 功能: 接管已打开的写句柄。参数: h 句柄（所有权转入，析构时关闭）；
            //   initial_size 初始逻辑大小（字节；新建文件为 0，追加文件为现有大小）。
            WinWritableFile(HANDLE h, uint64_t initial_size)
                : handle_(h), offset_(initial_size) {
            }

            // 析构只关句柄，不主动 Sync——何时持久化由调用方决定（与 POSIX 端一致）。
            ~WinWritableFile() override {
                if (handle_ != INVALID_HANDLE_VALUE) ::CloseHandle(handle_);
            }

            // 功能: 在当前逻辑末尾追加 data。线程安全: mu_ 串行化，可并发调用。
            Status Append(const Slice& data) override {
                std::lock_guard lk(mu_);
                return WriteAtLocked(data, offset_);
            }

            // 功能: 在显式偏移 offset（字节）处写入（不移动逻辑末尾除非越过它）。
            // 线程安全: mu_ 串行化；偏移由调用方保证不与其他写者冲突。
            Status AppendAt(const Slice& data, uint64_t offset) override {
                std::lock_guard lk(mu_);
                return WriteAtLocked(data, offset);
            }

            // Flush 语义 = 把字节交给底层文件，不保证落盘（与 POSIX 端
            // 「pwrite 已进内核即返回 OK」对齐）。同步 WriteFile 返回即满足，
            // 因此是无操作。落盘必须走 Sync()。
            // ★ 不能实现成 return Sync()：那会让每次 Flush 都触发
            // FlushFileBuffers（实测 ~1.17ms/次），把「排空用户态缓冲」
            // 这类轻量操作放大成 fsync 风暴（P1 写缓冲下每 64KiB 一次）。
            // 原实现 return Sync() 即该历史缺陷；全库唯一 Flush 调用点是
            // wal.cpp Reset 的排空，语义上只需「字节交给底层」，无操作即正确。
            Status Flush() override { return Status::OK(); }

            // 功能: 强制把文件数据刷到磁盘（持久化唯一入口）。
            // 原理: FlushFileBuffers 等价 POSIX fsync/fdatasync，阻塞至设备确认；
            //   WAL sync_wal=true 时每批调用一次，是写延迟的物理上限来源。
            // 线程安全: mu_ 串行化，与写入互斥，保证刷的是已提交的字节。
            Status Sync() override {
                std::lock_guard lk(mu_);
                const BOOL fok = ::FlushFileBuffers(handle_);
                if (!fok)
                    return Status::IOError(WinErrorMsg("FlushFileBuffers"));
                return Status::OK();
            }

            void SetPreallocation(size_t bytes) override { preallocate_chunk_ = bytes; }

            // FileAllocationInfo 只增加分配大小，不改 EOF，恢复路径看不到空洞尾。
            Status PrepareWrite(uint64_t offset, size_t len) override {
                if (preallocate_chunk_ == 0 || len == 0) return Status::OK();
                std::lock_guard lk(mu_);
                const uint64_t end = offset + static_cast<uint64_t>(len);
                if (end <= allocated_) return Status::OK();
                constexpr uint64_t kAlign = 4096;
                uint64_t next = allocated_ == 0 ? preallocate_chunk_ : allocated_;
                while (next < end) {
                    if (next > (std::numeric_limits<uint64_t>::max)() - preallocate_chunk_) break;
                    next += preallocate_chunk_;
                }
                next = (next + kAlign - 1) & ~(kAlign - 1);
                FILE_ALLOCATION_INFO info{};
                info.AllocationSize.QuadPart = static_cast<LONGLONG>(next);
                if (!::SetFileInformationByHandle(handle_, FileAllocationInfo,
                        &info, sizeof(info))) {
                    preallocate_chunk_ = 0;
                }
                allocated_ = next;
                return Status::OK();
            }

            // 当前逻辑文件大小（字节）；持锁读，保证与并发 Append 一致。
            uint64_t Size() const override {
                std::lock_guard lk(mu_);
                return offset_;
            }

        private:
            // 功能: 在 offset 处写完 data 的全部字节（调用方已持 mu_）。
            // 原理: 同步句柄的 WriteFile 从共享文件指针处写，故每轮先
            //   SetFilePointerEx 定位再写；这正是需要 mu_ 的原因——
            //   「定位+写」不是原子操作，并发会互相覆盖指针。
            // 参数: data 待写字节；offset 绝对偏移（字节）。返回: 写入结果。
            // 线程安全: 仅限已持 mu_ 时调用（Locked 后缀契约）。
            Status WriteAtLocked(const Slice& data, uint64_t offset) {
                if (data.size() == 0) return Status::OK();
                const uint64_t max_offset = static_cast<uint64_t>(
                    (std::numeric_limits<int64_t>::max)());
                // 分支: Win32 文件指针是带符号 64 位（LONGLONG），偏移+长度
                // 不得越过 int64 上限；先减后比避免加法溢出。
                if (data.size() > max_offset || offset > max_offset - data.size())
                    return Status::InvalidArgument("file offset out of range");

                size_t written = 0;
                // 循环: 短写重试——WriteFile 可能只写部分字节，逐段推进直到
                // 全部写完；出错或写 0 字节（无进展）立即终止防死循环。
                while (written < data.size()) {
                    LARGE_INTEGER position{};
                    position.QuadPart = static_cast<LONGLONG>(offset + written);
                    if (!::SetFilePointerEx(handle_, position, nullptr, FILE_BEGIN))
                        return Status::IOError(WinErrorMsg("SetFilePointerEx"));

                    // 1GiB（1<<30）：单次 WriteFile 的 DWORD 长度上限内的保守分片。
                    DWORD to_write = static_cast<DWORD>(
                        std::min<uint64_t>(data.size() - written, 1ull << 30));
                    DWORD n = 0;
                    if (!::WriteFile(handle_, data.data() + written, to_write,
                        &n, nullptr))
                        return Status::IOError(WinErrorMsg("WriteFile"));
                    // 分支: 成功但写 0 字节＝无进展，视为 I/O 错误而非继续空转。
                    if (n == 0) return Status::IOError("WriteFile returned 0");
                    written += n;
                }
                // 逻辑末尾只增不减：AppendAt 写到旧区域不回退 offset_。
                if (offset + written > offset_) offset_ = offset + written;
                return Status::OK();
            }

            HANDLE handle_;             // 同步写句柄；所有权在本对象，析构关闭
            mutable std::mutex mu_;     // 串行化「定位+写」与 Sync/Size；mutable 供 const Size 加锁
            uint64_t offset_ = 0;       // 逻辑追加位置/文件大小（字节）；受 mu_ 保护
            size_t   preallocate_chunk_ = 0;
            uint64_t allocated_ = 0;
        };

        // ============================================================================
        // WinRandomAccessFile：只读随机访问封装（SST/MANIFEST 读路径）。
        // 双句柄设计：同一文件打开两次——sync_handle_（普通同步句柄，旧加锁
        // 路径用）与 async_handle_（FILE_FLAG_OVERLAPPED，无锁路径/异步后端用），
        // 由 LSM_WIN_LOCKFREE_READ 静态开关选择，两条路径互不干扰。
        // ============================================================================
        class WinRandomAccessFile : public RandomAccessFile {
        public:
            // 功能: 接管两个已打开句柄与打开时的文件大小快照。
            // 参数: sync_handle/async_handle 句柄（所有权转入）；size 文件大小（字节，只读不变）。
            WinRandomAccessFile(HANDLE sync_handle, HANDLE async_handle, uint64_t size)
                : sync_handle_(sync_handle), async_handle_(async_handle), size_(size) {
            }

            // 析构关闭两个句柄；不 Sync（只读文件无需刷盘）。
            ~WinRandomAccessFile() override {
                if (sync_handle_ != INVALID_HANDLE_VALUE) ::CloseHandle(sync_handle_);
                if (async_handle_ != INVALID_HANDLE_VALUE) ::CloseHandle(async_handle_);
            }

            // 功能: 从 offset 读至多 n 字节到调用方缓冲 scratch，result 指向实际读到的部分。
            // 原理: 两条实现按 LSM_WIN_LOCKFREE_READ 静态开关分派（见下）。
            //   旧路径「加锁 + seek + read」把同一文件的并发读串行化；新路径用
            //   OVERLAPPED 把偏移随请求携带，不触碰共享文件指针，等价 POSIX pread，
            //   因此无需任何互斥即可多线程并发读同一文件。
            // 参数: offset 起始偏移（字节）；n 期望字节数；result 输出 Slice（指向 scratch）；
            //   scratch 调用方缓冲（容量 >= n，所有权在调用方）。
            // 返回: OK 时 result 为实际读到的字节（可能短于 n，如接近 EOF）。
            // 线程安全: 开关=1 完全无锁可并发；开关=0 由 mu_ 串行化。
            // 注意: 读越界按 EOF 截断而非报错，与 env_posix 语义一致。
            Status Read(uint64_t offset, size_t n,
                Slice* result, char* scratch) const override {
                // 分支: 起点已在 EOF 之后 → 空结果（不算错误）。
                if (offset >= size_) {
                    *result = Slice();
                    return Status::OK();
                }
                // 截断到文件剩余长度，避免越过 EOF 读。
                size_t to_read = std::min<uint64_t>(n, size_ - offset);
                if (to_read == 0) {
                    *result = Slice();
                    return Status::OK();
                }
                const uint64_t max_offset = static_cast<uint64_t>(
                    (std::numeric_limits<int64_t>::max)());
                // 分支: 范围校验——Win32 偏移为带符号 64 位，先减后比防溢出。
                if (to_read > max_offset - offset)
                    return Status::InvalidArgument("file range out of range");
                if (scratch == nullptr)
                    return Status::IOError("null scratch buffer");
                if (offset > static_cast<uint64_t>((std::numeric_limits<int64_t>::max)()))
                    return Status::InvalidArgument("file offset out of range");

                // P1 5.1：无锁并发随机读（等价 POSIX pread），可开关。
                // 默认关（沿用旧的加锁 SetFilePointerEx+ReadFile 串行路径），
                // 设 LSM_WIN_LOCKFREE_READ=1 启用 OVERLAPPED 无锁并发读。
                // 每次读用独立 OVERLAPPED（偏移写在 ov 内，不依赖共享文件指针）
                // + 每请求 event 同步等待，同一文件的多线程读不再互相串行。
                // async_handle_ 以 FILE_FLAG_OVERLAPPED 打开，且未被任何 IOCP
                // 绑定（async_io_win 后端同样走 event 等待），二者可安全共存。
                // 实测（P1 5.1）：开启后读吞吐 +14.8%；关闭时代码逐字保留，
                // 供紧邻同时段 A/B 对照与出问题时的回退保险。
                // 关键: magic static 保证开关只求值一次且线程安全；进程运行中
                //   改环境变量不生效（基准要求进程启动前设定）。
                static const bool lockfree = [] {
                    const char* e = std::getenv("LSM_WIN_LOCKFREE_READ");
                    return e != nullptr && std::atoi(e) != 0;
                }();
                // 分支: 开关=0 → 旧加锁路径（A/B 基线）。共享文件指针被
                // 「SetFilePointerEx+ReadFile」两步使用，必须 mu_ 串行化。
                if (!lockfree) {
                    std::lock_guard lk(mu_);
                    size_t done = 0;
                    // 循环: 分片读直到读满 to_read；EOF 或读 0 字节提前终止。
                    while (done < to_read) {
                        LARGE_INTEGER position{};
                        position.QuadPart = static_cast<LONGLONG>(offset + done);
                        if (!::SetFilePointerEx(sync_handle_, position, nullptr, FILE_BEGIN))
                            return Status::IOError(WinErrorMsg("SetFilePointerEx"));
                        // 1GiB 分片：DWORD 长度参数上限内的保守值。
                        DWORD chunk = static_cast<DWORD>(
                            std::min<uint64_t>(to_read - done, 1ull << 30));
                        DWORD got = 0;
                        if (!::ReadFile(sync_handle_, scratch + done, chunk, &got, nullptr)) {
                            // 分支: 同步句柄读越过 EOF 报 ERROR_HANDLE_EOF，
                            // 按已读字节收尾（正常边界），其余错误如实上报。
                            if (::GetLastError() == ERROR_HANDLE_EOF) break;
                            return Status::IOError(WinErrorMsg("ReadFile"));
                        }
                        if (got == 0) break;   // 无进展＝EOF，防死循环
                        done += got;
                    }
                    *result = Slice(scratch, done);
                    return Status::OK();
                }
                size_t done = 0;
                // 循环: OVERLAPPED 无锁读——每轮发起一笔带独立偏移的分片读并
                // 等待其完成，读满 to_read 或 EOF/无进展时终止。
                while (done < to_read) {
                    const uint64_t pos = offset + done;
                    // 原理: OVERLAPPED 的 Offset/OffsetHigh 就是本次请求的绝对
                    // 偏移，内核按它读，完全绕开句柄的共享文件指针——这正是
                    // pread 的语义，也是能去掉 mu_ 的根本原因。64 位偏移拆成
                    // 低/高两个 DWORD 填入。
                    OVERLAPPED ov{};
                    ov.Offset = static_cast<DWORD>(pos & 0xFFFFFFFFull);
                    ov.OffsetHigh = static_cast<DWORD>(pos >> 32);
                    // 每请求独立 event（手动复位、初始无信号）：不共享即无需
                    // 协调；未绑定 IOCP 的 OVERLAPPED 句柄靠该 event 通知完成。
                    ov.hEvent = ::CreateEventW(nullptr, TRUE, FALSE, nullptr);
                    if (ov.hEvent == nullptr)
                        return Status::IOError(WinErrorMsg("CreateEvent(read)"));

                    // 1GiB 分片：DWORD 长度参数上限内的保守值。
                    DWORD chunk = static_cast<DWORD>(
                        std::min<uint64_t>(to_read - done, 1ull << 30));
                    DWORD got = 0;
                    BOOL issued = ::ReadFile(async_handle_, scratch + done,
                        chunk, &got, &ov);
                    Status st = Status::OK();
                    // 分支: 发起失败不一定是错误——ERROR_IO_PENDING 表示已转入
                    // 后台执行（正常异步流程）；ERROR_HANDLE_EOF 是边界；其余真错。
                    if (!issued) {
                        DWORD err = ::GetLastError();
                        if (err == ERROR_IO_PENDING) {
                            // 等待本次 I/O 完成（bWait=TRUE），随后取字节数。
                            if (!::GetOverlappedResult(async_handle_, &ov, &got, TRUE)) {
                                DWORD e2 = ::GetLastError();
                                // 分支: EOF 按已读收尾；其余错误先恢复错误码
                                // 再格式化（WinErrorMsg 依赖 GetLastError）。
                                if (e2 != ERROR_HANDLE_EOF) {
                                    ::SetLastError(e2);
                                    st = Status::IOError(WinErrorMsg("GetOverlappedResult"));
                                }
                            }
                        }
                        else if (err != ERROR_HANDLE_EOF) {
                            st = Status::IOError(WinErrorMsg("ReadFile(overlapped)"));
                        }
                    }
                    // 分支: 发起即同步完成（缓存命中等）也要走 GetOverlappedResult
                    // 取准确字节数；bWait=FALSE 因为 I/O 已结束，无需再等。
                    else if (!::GetOverlappedResult(async_handle_, &ov, &got, FALSE)) {
                        DWORD e2 = ::GetLastError();
                        if (e2 != ERROR_HANDLE_EOF) {
                            ::SetLastError(e2);
                            st = Status::IOError(WinErrorMsg("GetOverlappedResult(sync)"));
                        }
                    }
                    // 关键: 必须先等完成再关 event——提前关闭会让内核向无效
                    // 句柄发完成通知；错误路径同样经由 st 统一走这里再返回。
                    ::CloseHandle(ov.hEvent);
                    if (!st.ok()) return st;
                    if (got == 0) break;   // 无进展＝EOF，防死循环
                    done += got;
                }
                *result = Slice(scratch, done);
                return Status::OK();
            }

            // 打开时的大小快照（字节）；SST 不可变，无需加锁。
            uint64_t Size() const override { return size_; }

            // 暴露 OVERLAPPED 句柄给 async_io_win 后端提交批量异步读。
            void* NativeHandle() const override {
                return reinterpret_cast<void*>(async_handle_);
            }

        private:
            HANDLE sync_handle_;   // 同步句柄：旧加锁路径专用；所有权在本对象
            HANDLE async_handle_;  // FILE_FLAG_OVERLAPPED 句柄：无锁路径/异步后端共用
            uint64_t size_;        // 打开时文件大小（字节）；只读文件恒定，无锁访问
            mutable std::mutex mu_;   // 仅旧路径（LSM_WIN_LOCKFREE_READ 未开）使用
        };

        // ============================================================================
        // WinFileSystem：FileSystem 接口的 Windows 实现（无状态，进程单例）。
        // ============================================================================
        class WinFileSystem : public FileSystem {
        public:
            // 功能: 新建（或清空重建）写文件。CREATE_ALWAYS＝存在即截断。
            // 参数: path UTF-8 路径；result 输出文件对象。返回: 打开结果。
            // 线程安全: 无内部状态，可并发（同名文件的并发创建由上层协调）。
            Status NewWritableFile(const std::string& path,
                std::unique_ptr<WritableFile>* result) override {
                HANDLE h = CreateHandle(path, GENERIC_WRITE, CREATE_ALWAYS,
                    FILE_ATTRIBUTE_NORMAL);
                if (h == INVALID_HANDLE_VALUE)
                    return Status::IOError(WinErrorMsg("CreateFile(W): " + path));
                *result = std::make_unique<WinWritableFile>(h, 0);
                return Status::OK();
            }

            // 功能: 打开可追加文件（不存在则创建，存在保留内容）。OPEN_ALWAYS。
            // 注意: 需读现有大小作为初始 offset_，故带 GENERIC_READ；
            //   GetFileSizeEx 失败须关句柄防泄漏。
            Status NewAppendableFile(const std::string& path,
                std::unique_ptr<WritableFile>* result) override {
                HANDLE h = CreateHandle(path, GENERIC_WRITE | GENERIC_READ,
                    OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL);
                if (h == INVALID_HANDLE_VALUE)
                    return Status::IOError(WinErrorMsg("CreateFile(A): " + path));

                LARGE_INTEGER sz{};
                if (!::GetFileSizeEx(h, &sz)) {
                    ::CloseHandle(h);
                    return Status::IOError(WinErrorMsg("GetFileSizeEx: " + path));
                }
                *result = std::make_unique<WinWritableFile>(
                    h, static_cast<uint64_t>(sz.QuadPart));
                return Status::OK();
            }

            // 功能: 打开只读随机访问文件；同一文件开两个句柄（同步 + OVERLAPPED），
            //   支撑 Read 的双路径开关（见 WinRandomAccessFile）。
            // 注意: 任一步失败都要回收已开句柄，并用 SetLastError 恢复原始
            //   错误码（CloseHandle 会覆盖 GetLastError）。
            Status NewRandomAccessFile(const std::string& path,
                std::unique_ptr<RandomAccessFile>* result) override {
                HANDLE sync_handle = CreateHandle(path, GENERIC_READ, OPEN_EXISTING,
                    FILE_ATTRIBUTE_NORMAL);
                if (sync_handle == INVALID_HANDLE_VALUE)
                    return Status::IOError(WinErrorMsg("CreateFile(R): " + path));

                HANDLE async_handle = CreateHandle(path, GENERIC_READ, OPEN_EXISTING,
                    FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED);
                if (async_handle == INVALID_HANDLE_VALUE) {
                    DWORD err = ::GetLastError();
                    ::CloseHandle(sync_handle);
                    ::SetLastError(err);
                    return Status::IOError(WinErrorMsg("CreateFile(R, overlapped): " + path));
                }

                LARGE_INTEGER sz{};
                if (!::GetFileSizeEx(sync_handle, &sz)) {
                    DWORD err = ::GetLastError();
                    ::CloseHandle(sync_handle);
                    ::CloseHandle(async_handle);
                    ::SetLastError(err);
                    return Status::IOError(WinErrorMsg("GetFileSizeEx: " + path));
                }
                *result = std::make_unique<WinRandomAccessFile>(
                    sync_handle, async_handle, static_cast<uint64_t>(sz.QuadPart));
                return Status::OK();
            }

            // 功能: 判断文件是否存在。OK=存在；NotFound=不存在；其余 IOError。
            // 原理: GetFileAttributesW 一次调用即可判存在，无需打开句柄。
            Status FileExists(const std::string& path) override {
                std::wstring wpath = port::Utf8ToWide(path);
                DWORD attrs = ::GetFileAttributesW(wpath.c_str());
                if (attrs != INVALID_FILE_ATTRIBUTES) return Status::OK();

                DWORD err = ::GetLastError();
                // 分支: 仅「文件/路径不存在」算 NotFound；权限等其他失败是 IOError。
                if (err == ERROR_FILE_NOT_FOUND || err == ERROR_PATH_NOT_FOUND)
                    return Status::NotFound(path);
                ::SetLastError(err);
                return Status::IOError(WinErrorMsg("GetFileAttributesW: " + path));
            }

            // 功能: 查询文件大小（字节），输出到 *size。
            // 原理: 属性接口返回高/低两个 DWORD，拼回 64 位大小。
            Status GetFileSize(const std::string& path, uint64_t* size) override {
                std::wstring wpath = port::Utf8ToWide(path);
                WIN32_FILE_ATTRIBUTE_DATA info{};
                if (!::GetFileAttributesExW(wpath.c_str(), GetFileExInfoStandard, &info))
                    return Status::IOError(WinErrorMsg("GetFileAttributesEx: " + path));
                *size = (static_cast<uint64_t>(info.nFileSizeHigh) << 32) |
                    static_cast<uint64_t>(info.nFileSizeLow);
                return Status::OK();
            }

            // 功能: 删除文件。★ 因为 #undef DeleteFile，这里的 DeleteFile 是真实方法名
            Status DeleteFile(const std::string& path) override {
                std::wstring wpath = port::Utf8ToWide(path);
                if (!::DeleteFileW(wpath.c_str()))
                    return Status::IOError(WinErrorMsg("DeleteFileW: " + path));
                return Status::OK();
            }

            // 功能: 把文件截断/扩展到 size 字节（SetFilePointerEx + SetEndOfFile）。
            // 注意: 截断后 FlushFileBuffers 确保长度变更持久化；各步错误码
            //   先保存、关句柄后再恢复上报（CloseHandle 会覆盖 GetLastError）。
            Status TruncateFile(const std::string& path, uint64_t size) override {
                // 分支: 目标长度超出 Win32 带符号偏移上限 → 参数错误。
                if (size > static_cast<uint64_t>((std::numeric_limits<int64_t>::max)()))
                    return Status::InvalidArgument("truncate size out of range");
                std::wstring wpath = port::Utf8ToWide(path);
                HANDLE handle = ::CreateFileW(wpath.c_str(), GENERIC_WRITE,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
                if (handle == INVALID_HANDLE_VALUE)
                    return Status::IOError(WinErrorMsg("CreateFile(truncate): " + path));
                LARGE_INTEGER position{};
                position.QuadPart = static_cast<LONGLONG>(size);
                BOOL ok = ::SetFilePointerEx(handle, position, nullptr, FILE_BEGIN) &&
                    ::SetEndOfFile(handle);
                DWORD error = ok ? ERROR_SUCCESS : ::GetLastError();
                if (ok) ok = ::FlushFileBuffers(handle);
                if (!ok && error == ERROR_SUCCESS) error = ::GetLastError();
                ::CloseHandle(handle);
                if (!ok) {
                    ::SetLastError(error);
                    return Status::IOError(WinErrorMsg("truncate: " + path));
                }
                return Status::OK();
            }

            // 功能: 原子替换式重命名（CURRENT/MANIFEST 切换的持久化关键）。
            // 原理: MOVEFILE_REPLACE_EXISTING 允许覆盖已存在目标（等价 POSIX
            //   rename 的替换语义）；MOVEFILE_WRITE_THROUGH 等目录项真正落盘
            //   才返回——弥补 NTFS 目录句柄无法 fsync 的能力缺口（见 SyncDir）。
            // CP-02: 源是目录时（检查点 tmp→dir 原子发布）不能带
            //   MOVEFILE_REPLACE_EXISTING——该标志仅支持替换文件，对目录
            //   源会导致 MoveFileExW 失败（ERROR_ACCESS_DENIED）。目录改名
            //   要求目标不存在（调用方保证），同卷目录 rename 本身原子。
            Status RenameFile(const std::string& src, const std::string& dst) override {
                std::wstring wsrc = port::Utf8ToWide(src);
                std::wstring wdst = port::Utf8ToWide(dst);
                DWORD flags = MOVEFILE_WRITE_THROUGH;
                const DWORD attrs = ::GetFileAttributesW(wsrc.c_str());
                if (attrs == INVALID_FILE_ATTRIBUTES)
                    return Status::IOError(WinErrorMsg("GetFileAttributesW: " + src));
                if (!(attrs & FILE_ATTRIBUTE_DIRECTORY))
                    flags |= MOVEFILE_REPLACE_EXISTING;
                if (!::MoveFileExW(wsrc.c_str(), wdst.c_str(), flags))
                    return Status::IOError(WinErrorMsg("MoveFileExW: " + src + " -> " + dst));
                return Status::OK();
            }

            // 功能: 目录不存在则创建（幂等）。
            Status CreateDirIfMissing(const std::string& path) override {
                std::wstring wpath = port::Utf8ToWide(path);
                if (!::CreateDirectoryW(wpath.c_str(), nullptr)) {
                    DWORD err = ::GetLastError();
                    // 分支: 已存在视为成功（IfMissing 语义）；其余失败上报。
                    if (err != ERROR_ALREADY_EXISTS)
                        return Status::IOError(WinErrorMsg("CreateDirectoryW: " + path));
                }
                return Status::OK();
            }

            // 功能: 枚举目录直接子项（文件名 UTF-8），写入 *result（先清空）。
            // 原理: FindFirstFileW/FindNextFileW 遍历 "dir/*" 通配；空目录
            //   表现为 FindFirst 返回 ERROR_FILE_NOT_FOUND，按空列表成功处理。
            Status GetChildren(const std::string& dir,
                std::vector<std::string>* result) override {
                std::wstring pattern = port::Utf8ToWide(dir + "/*");
                WIN32_FIND_DATAW data{};
                HANDLE h = ::FindFirstFileW(pattern.c_str(), &data);
                if (h == INVALID_HANDLE_VALUE) {
                    DWORD err = ::GetLastError();
                    // 分支: 通配无匹配＝空目录（正常）；其他错误如实上报。
                    if (err == ERROR_FILE_NOT_FOUND) {
                        result->clear();
                        return Status::OK();
                    }
                    return Status::IOError(WinErrorMsg("FindFirstFileW: " + dir));
                }
                result->clear();
                // 循环: do-while 保证首个结果（已在 data 中）也被处理。
                // PL-D4: FindNextFileW 返回 FALSE 须区分 ERROR_NO_MORE_FILES
                //   （枚举正常结束）与其他错误（如 ERROR_ACCESS_DENIED）——
                //   吞错会把不完整列表当完整，恢复/清理路径据此误判文件缺失。
                //   错误时清空输出并如实上报（先存错误码，FindClose 会覆盖）。
                for (;;) {
                    const wchar_t* name = data.cFileName;
                    // 跳过 "." / ".." 伪目录项，与 POSIX readdir 行为对齐。
                    if (std::wcscmp(name, L".") != 0 && std::wcscmp(name, L"..") != 0)
                        result->push_back(port::WideToUtf8(name));
                    if (::FindNextFileW(h, &data)) continue;
                    const DWORD err = ::GetLastError();
                    ::FindClose(h);
                    if (err == ERROR_NO_MORE_FILES) return Status::OK();
                    result->clear();
                    ::SetLastError(err);
                    return Status::IOError(WinErrorMsg("FindNextFileW: " + dir));
                }
            }

            // 功能: 持久化目录元数据（新建文件/rename 的目录项），防掉电丢
            //   CURRENT/MANIFEST。对应 POSIX 的 open(O_DIRECTORY)+fsync。
            // 原理: Windows 打开目录句柄必须带 FILE_FLAG_BACKUP_SEMANTICS；
            //   NTFS 拒绝对目录 FlushFileBuffers 时按平台能力限制放行（见下），
            //   目录项持久化由 RenameFile 的 MOVEFILE_WRITE_THROUGH 兜底。
            Status SyncDir(const std::string& dir) override {
                std::wstring wdir = port::Utf8ToWide(dir);
                HANDLE h = ::CreateFileW(wdir.c_str(),
                    GENERIC_READ | GENERIC_WRITE,
                    FILE_SHARE_READ | FILE_SHARE_WRITE,
                    nullptr,
                    OPEN_EXISTING,
                    FILE_FLAG_BACKUP_SEMANTICS,
                    nullptr);
                // FlushFileBuffers requires a handle granted GENERIC_WRITE.
                // A read-only fallback can never prove a successful directory flush;
                // treating its expected ERROR_ACCESS_DENIED as "unsupported" would
                // silently turn an access failure into a durability success.
                // Fail closed if a writable directory handle cannot be obtained.
                if (h == INVALID_HANDLE_VALUE)
                    return Status::IOError(WinErrorMsg("CreateFile(dir, write): " + dir));

                BOOL ok = ::FlushFileBuffers(h);
                DWORD err = ok ? ERROR_SUCCESS : ::GetLastError();
                ::CloseHandle(h);
                if (ok) return Status::OK();

                // Only explicit unsupported-operation errors are best-effort.
                // ERROR_ACCESS_DENIED is not equivalent: it may indicate an ACL or
                // access-rights failure and must never be reported as durable success.
                // MOVEFILE_WRITE_THROUGH remains an additional rename guarantee,
                // not a substitute for a successful SyncDir call in every operation.
                if (err == ERROR_INVALID_FUNCTION || err == ERROR_NOT_SUPPORTED)
                    return Status::OK();
                ::SetLastError(err);
                return Status::IOError(WinErrorMsg("FlushFileBuffers(dir): " + dir));
            }

            // 功能: 获取 DB 目录的进程间互斥锁（LOCK 文件），防止双进程写同一库。
            // 原理: LockFileEx 字节范围锁（锁全文件 MAXDWORD×2 段），
            //   FAIL_IMMEDIATELY 非阻塞——已被他人持有立即失败而非等待。
            // 参数: path 锁文件路径；handle 输出句柄（UnlockFile 时归还）。
            // ★ 注意成员名 LockFile / UnlockFile 会遮蔽同名 Win32 函数，
            //   因此实现里一律用 ::LockFileEx / ::UnlockFileEx。
            Status LockFile(const std::string& path, void** handle) override {
                if (!handle) return Status::InvalidArgument("null lock handle output");
                *handle = nullptr;
                std::wstring wpath = port::Utf8ToWide(path);
                HANDLE h = ::CreateFileW(wpath.c_str(), GENERIC_READ | GENERIC_WRITE,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    nullptr, OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
                if (h == INVALID_HANDLE_VALUE)
                    return Status::IOError(WinErrorMsg("CreateFile(lock): " + path));

                OVERLAPPED ov{};
                // 分支: 加锁失败（含已被占用）→ 关句柄、恢复错误码后上报。
                if (!::LockFileEx(h, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
                    0, MAXDWORD, MAXDWORD, &ov)) {
                    DWORD err = ::GetLastError();
                    ::CloseHandle(h);
                    ::SetLastError(err);
                    return Status::IOError(WinErrorMsg("LockFileEx: " + path));
                }
                *handle = static_cast<void*>(h);
                return Status::OK();
            }

            // 功能: 释放 LockFile 获得的锁并关闭句柄。
            // 注意: 解锁与关句柄都要执行；错误码先存后恢复，两步失败分别上报。
            Status UnlockFile(void* handle) override {
                if (!handle) return Status::InvalidArgument("null lock handle");
                HANDLE h = static_cast<HANDLE>(handle);
                OVERLAPPED ov{};
                BOOL ok = ::UnlockFileEx(h, 0, MAXDWORD, MAXDWORD, &ov);
                DWORD err = ok ? ERROR_SUCCESS : ::GetLastError();
                BOOL closed = ::CloseHandle(h);
                if (!ok) {
                    ::SetLastError(err);
                    return Status::IOError(WinErrorMsg("UnlockFileEx"));
                }
                if (!closed) return Status::IOError(WinErrorMsg("CloseHandle(lock)"));
                return Status::OK();
            }

            // ★ B.4: 硬链接（检查点 SST 共享底层数据）。CreateHardLinkW 参数
            //   顺序是「新链接在前、现有文件在后」（与 POSIX link 相反）。
            //   NTFS 同卷内 O(1)；跨卷（ERROR_NOT_SAME_DEVICE）、FAT/exFAT
            //   不支持等失败一律 IOError，由 DB::CreateCheckpoint 回退复制。
            //   DeleteFileW 对硬链接只删该目录项，另一链接数据不受影响。
            Status LinkFile(const std::string& src, const std::string& dst) override {
                std::wstring wsrc = port::Utf8ToWide(src);
                std::wstring wdst = port::Utf8ToWide(dst);
                if (!::CreateHardLinkW(wdst.c_str(), wsrc.c_str(), nullptr))
                    return Status::IOError(WinErrorMsg("CreateHardLinkW: " + src + " -> " + dst));
                return Status::OK();
            }

            // ★ B.4: 全量复制（硬链接不可用时的回退路径）。CopyFileW 第三参
            //   bFailIfExists=FALSE 即覆盖已存在目标；系统调用内部走缓存 I/O，
            //   优于基类逐块读写。CopyFileW 成功不等于目标文件数据已持久化，
            //   因此必须再对目标句柄执行 FlushFileBuffers，失败时拒绝报告成功。
            Status CopyFile(const std::string& src, const std::string& dst) override {
                std::wstring wsrc = port::Utf8ToWide(src);
                std::wstring wdst = port::Utf8ToWide(dst);
                if (!::CopyFileW(wsrc.c_str(), wdst.c_str(), FALSE))
                    return Status::IOError(WinErrorMsg("CopyFileW: " + src + " -> " + dst));

                HANDLE copied = CreateHandle(dst, GENERIC_WRITE, OPEN_EXISTING,
                    FILE_ATTRIBUTE_NORMAL);
                if (copied == INVALID_HANDLE_VALUE)
                    return Status::IOError(WinErrorMsg("CreateFile(checkpoint copy): " + dst));
                if (!::FlushFileBuffers(copied)) {
                    const Status flush_error = Status::IOError(
                        WinErrorMsg("FlushFileBuffers(checkpoint copy): " + dst));
                    ::CloseHandle(copied);
                    return flush_error;
                }
                if (!::CloseHandle(copied))
                    return Status::IOError(WinErrorMsg("CloseHandle(checkpoint copy): " + dst));
                return Status::OK();
            }

        private:
            // 功能: CreateFileW 的薄封装——统一 UTF-8 转宽字符与共享模式。
            // 原理: FILE_SHARE_READ|WRITE|DELETE 允许同一文件多句柄/多访问方式
            //   并存（双句柄随机读、读写并行都依赖它）；进程互斥靠 LockFileEx
            //   而非独占共享模式。参数: 访问权限/创建方式/属性标志（Win32 语义）。
            static HANDLE CreateHandle(const std::string& path,
                DWORD desired_access,
                DWORD creation,
                DWORD attrs) {
                std::wstring wpath = port::Utf8ToWide(path);
                return ::CreateFileW(wpath.c_str(), desired_access,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    nullptr, creation, attrs, nullptr);
            }
        };

    } // namespace 匿名

    // ============================================================================
    // Default()：全局单例，进程生命周期内不变。
    // 分支: 测试注入（DefaultForTesting）优先，供故障注入/内存文件系统替换。
    // 线程安全: magic static 初始化线程安全；WinFileSystem 无状态可并发。
    // ============================================================================
    FileSystem* FileSystem::Default() {
        if (auto* override = DefaultForTesting()) return override;
        static WinFileSystem fs;
        return &fs;
    }

} // namespace lsm