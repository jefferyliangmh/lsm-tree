// ============================================================================
// 文件: src/env_posix.cpp
// 模块: 平台层（FileSystem 的 POSIX 实现，Linux + macOS 共用）
// 职责: 用 POSIX 系统调用实现 env.h 抽象的文件读写/目录/进程锁原语。
//
// 关键实现要点：
//   - PRead/PWrite 用 pread/pwrite（无 lseek，线程安全）
//   - Sync 用 fdatasync（Linux）或 fcntl(F_FULLFSYNC)（macOS，穿透设备缓存）
//   - RenameFile 用 rename(2)，POSIX 保证原子性（同一文件系统内）
//   - SyncDir 用 open(O_DIRECTORY) + fsync，确保 rename 持久化
//
// 原理: pread/pwrite 把偏移作为参数随调用传入，不修改也不依赖文件的共享
//   偏移（区别于 lseek+read/write），同一 fd 天然可多线程并发读写——
//   Windows 端的 OVERLAPPED 去锁读（env_win.cpp 5.1）就是对齐此语义。
// 注意事项: 平台判断只允许出现在 port/port.h 与 CMakeLists.txt，本文件由
//   CMake 按平台选择编译；测量陷阱——WSL /mnt/c 上 fdatasync≈2µs 是 9p
//   文件系统不落真盘的假象，性能结论必须在原生文件系统（ext4 等）上得出。
// ============================================================================
#include "lsm/env.h"

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <limits>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__linux__)
#include <linux/falloc.h>
#endif

#include "port/port.h"

namespace lsm {

// ============================================================================
// lsm::port 平台查询（外部链接，声明见 port_posix.h）
// ★ 必须放在匿名命名空间外，否则链接器找不到符号。
// ============================================================================
namespace port {

// 功能: 查询物理内存总量（字节），供调参工具按内存规模定 cache 容量。
// 原理: sysconf 取物理页数与页大小相乘；Linux/macOS 均支持这两个名字。
// 返回: 总字节数；任一项查询失败（返回 -1）则返回 0，调用方回退默认。
// 线程安全: sysconf 可并发。
uint64_t PhysicalMemoryBytes() {
    const long pages = ::sysconf(_SC_PHYS_PAGES);
    const long page_size = ::sysconf(_SC_PAGESIZE);
    // 分支: 任一查询不可用 → 返回 0，不抛异常。
    if (pages <= 0 || page_size <= 0) return 0;
    return static_cast<uint64_t>(pages) * static_cast<uint64_t>(page_size);
}

} // namespace port

namespace {

// 功能: 把当前 errno 格式化为 "前缀: 错误描述"。
// 注意: errno 线程局部；须在失败调用后立即使用（中途系统调用会覆盖它，
//   见各处 saved_errno 保存手法）。
std::string ErrnoMsg(const std::string& prefix) {
    return prefix + ": " + std::strerror(errno);
}

// ============================================================================
// PosixWritableFile：顺序写文件封装（WAL/SST/MANIFEST 共用）。
//
// 内部维护 offset_，Append 自动递增；AppendAt 用显式 offset。
// 析构时 close，不主动 fsync（由调用方决定何时 Sync）。
// 并发属性: pwrite 自带偏移、无共享指针竞争，但 offset_ 的读改写非原子，
//   同一对象的并发 Append 需由上层（如 WAL 的写锁）串行化。
// ============================================================================
class PosixWritableFile : public WritableFile {
public:
    // 功能: 接管已打开的 fd（所有权转入）；用 fstat 取现有大小作为初始
    //   追加位置——新建文件为 0，追加打开则为现有长度。
    explicit PosixWritableFile(int fd) : fd_(fd) {
        struct stat st{};
        if (::fstat(fd_, &st) == 0) offset_ = st.st_size;
    }

    // 析构只 close 不 fsync——持久化时机由调用方决定。
    ~PosixWritableFile() override {
        if (fd_ >= 0) ::close(fd_);
    }

    // 功能: 在当前逻辑末尾追加 data（委托 AppendAt）。
    Status Append(const Slice& data) override {
        return AppendAt(data, offset_);
    }

    // 功能: 在绝对偏移 offset（字节）处写完 data 全部字节。
    // 原理: pwrite 偏移随调用传入，不动共享文件指针；返回即字节已进内核
    //   页缓存（不保证落盘），这正是 Flush 可为无操作的语义基础。
    // 参数: data 待写字节；offset 绝对偏移。返回: 写入结果。
    // 线程安全: 系统调用本身可并发；offset_ 更新需上层串行化（见类注释）。
    Status AppendAt(const Slice& data, uint64_t offset) override {
        size_t written = 0;
        // 循环: 短写重试——pwrite 可能只写部分字节，逐段推进直到写完；
        // 非 EINTR 错误立即终止返回。
        while (written < data.size()) {
            ssize_t n = ::pwrite(fd_, data.data() + written,
                                 data.size() - written,
                                 static_cast<off_t>(offset + written));
            if (n < 0) {
                // 分支: 被信号打断（EINTR）不是错误，重试同一位置；其余上报。
                if (errno == EINTR) continue;
                return Status::IOError(ErrnoMsg("pwrite"));
            }
            written += static_cast<size_t>(n);
        }
        // 逻辑末尾只增不减：写旧区域不回退 offset_。
        if (offset + written > offset_) offset_ = offset + written;
        return Status::OK();
    }

    // Flush 语义 = 字节交给底层即可，不保证落盘：pwrite 返回时已进内核，
    // 故无操作（Windows 端 WinWritableFile::Flush 与此对齐）。落盘走 Sync()。
    Status Flush() override {
        return Status::OK();   // pwrite 已经写入内核
    }

    // 功能: 强制数据落盘（持久化唯一入口；WAL sync_wal=true 每批一次）。
    // 原理: Linux 用 fdatasync——只刷数据与「取回数据所必需」的元数据
    //   （如文件长度），不刷 mtime 等无关元数据，比 fsync 少一次元数据
    //   日志提交，追加写场景更快。
    // PL-D5: macOS 的 fsync 只把数据交给设备，不保证穿透设备易失写缓存
    //   （掉电可丢已确认写）；必须用 fcntl(F_FULLFSYNC) 强制设备刷缓存
    //   （SQLite/PostgreSQL 同款实践）。失败一律 IOError，不静默回退普通
    //   fsync——把弱持久化伪装成强持久化比报错更危险。
    // 注意: 此处的 __APPLE__ 分支属平台原语差异（与 port 层同类），
    //   业务代码不得效仿写平台 #ifdef。本机（Windows）无法实测 macOS
    //   路径，需在 macOS 目标上验证。
    Status Sync() override {
#ifdef __APPLE__
        if (::fcntl(fd_, F_FULLFSYNC) == -1)
            return Status::IOError(ErrnoMsg("fcntl(F_FULLFSYNC)"));
#else
        if (::fdatasync(fd_) != 0) return Status::IOError(ErrnoMsg("fdatasync"));
#endif
        return Status::OK();
    }

    void SetPreallocation(size_t bytes) override { preallocate_chunk_ = bytes; }

    // 用 FALLOC_FL_KEEP_SIZE 预留盘区，st_size 仍由实际 pwrite 推进。
    // 失败（文件系统不支持）只记一次，不让写路径失败。
    Status PrepareWrite(uint64_t offset, size_t len) override {
        if (preallocate_chunk_ == 0 || len == 0) return Status::OK();
        const uint64_t end = offset + static_cast<uint64_t>(len);
        if (end <= allocated_) return Status::OK();
        uint64_t next = allocated_ == 0 ? preallocate_chunk_ : allocated_;
        while (next < end) {
            if (next > (std::numeric_limits<uint64_t>::max)() - preallocate_chunk_) break;
            next += preallocate_chunk_;
        }
#if defined(__linux__)
        if (::fallocate(fd_, FALLOC_FL_KEEP_SIZE, 0, static_cast<off_t>(next)) != 0) {
            // 不支持或临时失败：放弃后续重试，写入仍走普通分配。
            preallocate_chunk_ = 0;
        }
#else
        (void)next;
#endif
        allocated_ = next;
        return Status::OK();
    }

    // 当前逻辑文件大小（字节）；与并发写的可见性由上层串行化保证。
    uint64_t Size() const override { return offset_; }

private:
    int      fd_;          // 文件描述符；所有权在本对象，析构 close
    uint64_t offset_ = 0;  // 逻辑追加位置/文件大小（字节）；并发 Append 需上层串行化
    size_t   preallocate_chunk_ = 0;
    uint64_t allocated_ = 0;
};

// ============================================================================
// PosixRandomAccessFile：只读随机访问封装（SST/MANIFEST 读路径）。
//
// 每次 Read 用 pread，无共享偏移，天然线程安全（无需任何互斥锁）——
// Windows 端 LSM_WIN_LOCKFREE_READ=1 的 OVERLAPPED 路径即对齐此语义。
// ============================================================================
class PosixRandomAccessFile : public RandomAccessFile {
public:
    // 功能: 接管只读 fd 与打开时的大小快照。参数: size 文件大小（字节，SST 不可变）。
    PosixRandomAccessFile(int fd, uint64_t size) : fd_(fd), size_(size) {}

    ~PosixRandomAccessFile() override {
        if (fd_ >= 0) ::close(fd_);
    }

    // 功能: 从 offset 读至多 n 字节到 scratch，result 指向实际读到的部分。
    // 原理: pread 原子地「按给定偏移读」，多线程读同一 fd 互不干扰。
    // 参数: offset 起始偏移（字节）；n 期望字节数；result 输出 Slice；
    //   scratch 调用方缓冲（容量 >= n）。返回: OK（可能短读，越界按 EOF 截断）。
    // 线程安全: 完全无锁，可并发。
    Status Read(uint64_t offset, size_t n,
                Slice* result, char* scratch) const override {
        // 分支: 起点在 EOF 之后 → 空结果（不算错误）。
        if (offset >= size_) {
            *result = Slice();
            return Status::OK();
        }
        // 截断到文件剩余长度，避免越过 EOF。
        size_t to_read = std::min<uint64_t>(n, size_ - offset);
        size_t done = 0;
        // 循环: 短读重试直到读满 to_read；EOF（r==0）或非 EINTR 错误终止。
        while (done < to_read) {
            ssize_t r = ::pread(fd_, scratch + done, to_read - done,
                                static_cast<off_t>(offset + done));
            if (r < 0) {
                // 分支: 信号打断重试同一位置；真实错误上报。
                if (errno == EINTR) continue;
                return Status::IOError(ErrnoMsg("pread"));
            }
            if (r == 0) break;   // EOF（不应发生，size_ 已知）
            done += static_cast<size_t>(r);
        }
        *result = Slice(scratch, done);
        return Status::OK();
    }

    // 打开时的大小快照（字节）；只读文件恒定，无锁访问。
    uint64_t Size() const override { return size_; }

    // 把 fd 编码成 void* 暴露给异步后端（async_io_uring 解码回 int 用）。
    void* NativeHandle() const override {
        return reinterpret_cast<void*>(static_cast<intptr_t>(fd_));
    }

private:
    int      fd_;     // 只读文件描述符；所有权在本对象，析构 close
    uint64_t size_;   // 打开时文件大小（字节）；恒定，可无锁读
};

// ============================================================================
// PosixFileSystem：FileSystem 接口的 POSIX 实现（无状态，进程单例）。
// ============================================================================
class PosixFileSystem : public FileSystem {
public:
    // 功能: 新建（或清空重建）写文件：O_RDWR|O_CREAT|O_TRUNC。
    // 参数: path 路径；result 输出文件对象。返回: 打开结果。
    // 线程安全: 无内部状态，可并发（同名文件并发创建由上层协调）。
    Status NewWritableFile(const std::string& path,
                           std::unique_ptr<WritableFile>* result) override {
        int fd = ::open(path.c_str(),
                        port::kOpenReadWriteCreate | port::kOpenTruncate,
                        port::kDefaultFileMode);
        if (fd < 0) {
            // 目录可能不存在：尝试 O_CREAT 一次不行就报错
            return Status::IOError(ErrnoMsg("open for write: " + path));
        }
        *result = std::make_unique<PosixWritableFile>(fd);
        return Status::OK();
    }

    // 功能: 打开只读随机访问文件；fstat 取大小快照供 EOF 截断判断。
    // 注意: fstat 失败须 close 防 fd 泄漏。
    Status NewRandomAccessFile(const std::string& path,
                               std::unique_ptr<RandomAccessFile>* result) override {
        int fd = ::open(path.c_str(), port::kOpenReadOnly);
        if (fd < 0) return Status::IOError(ErrnoMsg("open for read: " + path));
        struct stat st{};
        if (::fstat(fd, &st) != 0) {
            ::close(fd);
            return Status::IOError(ErrnoMsg("fstat: " + path));
        }
        *result = std::make_unique<PosixRandomAccessFile>(
            fd, static_cast<uint64_t>(st.st_size));
        return Status::OK();
    }

    // 功能: 判断文件存在（access F_OK）。OK=存在；NotFound=确定不存在；
    //   其余失败（权限 EACCES、路径过长 ENAMETOOLONG、I/O 错误等）IOError。
    // PL-D3: 不能把一切失败都当 NotFound——恢复路径会把权限/瞬时错误误判为
    //   「文件丢失」，进而走重建/清理分支破坏数据；与 env_win 口径对齐。
    Status FileExists(const std::string& path) override {
        if (::access(path.c_str(), F_OK) == 0) return Status::OK();
        const int err = errno;
        if (err == ENOENT || err == ENOTDIR) return Status::NotFound(path);
        errno = err;
        return Status::IOError(ErrnoMsg("access: " + path));
    }

    // 功能: 查询文件大小（字节），输出到 *size。
    Status GetFileSize(const std::string& path, uint64_t* size) override {
        struct stat st{};
        if (::stat(path.c_str(), &st) != 0)
            return Status::IOError(ErrnoMsg("stat: " + path));
        *size = static_cast<uint64_t>(st.st_size);
        return Status::OK();
    }

    // 功能: 删除文件（unlink 目录项；已打开 fd 仍可继续读写直至关闭）。
    Status DeleteFile(const std::string& path) override {
        if (::unlink(path.c_str()) != 0)
            return Status::IOError(ErrnoMsg("unlink: " + path));
        return Status::OK();
    }

    // 功能: 截断/扩展文件到 size 字节（ftruncate）。
    // 注意: errno 先保存再 close（close 可能覆盖它），失败时恢复后上报。
    Status TruncateFile(const std::string& path, uint64_t size) override {
        // 分支: 目标长度超出 off_t 表示范围 → 参数错误。
        if (size > static_cast<uint64_t>((std::numeric_limits<off_t>::max)()))
            return Status::InvalidArgument("truncate size out of range");
        int fd = ::open(path.c_str(), O_RDWR);
        if (fd < 0) return Status::IOError(ErrnoMsg("open for truncate: " + path));
        int result = ::ftruncate(fd, static_cast<off_t>(size));
        int saved_errno = errno;
        ::close(fd);
        if (result != 0) {
            errno = saved_errno;
            return Status::IOError(ErrnoMsg("ftruncate: " + path));
        }
        return Status::OK();
    }

    // 功能: 原子替换式重命名（CURRENT/MANIFEST 切换的关键原语）。
    // 注意: 原子性只保证目录项切换瞬间；掉电持久性还需随后 SyncDir。
    Status RenameFile(const std::string& src, const std::string& dst) override {
        // POSIX rename 对同一文件系统内的操作是原子的
        if (::rename(src.c_str(), dst.c_str()) != 0)
            return Status::IOError(ErrnoMsg("rename: " + src + " -> " + dst));
        return Status::OK();
    }

    // 功能: 目录不存在则创建（幂等；EEXIST 视为成功）。
    // 0755: rwxr-xr-x，属主可写、他人只读进入的常规目录权限。
    Status CreateDirIfMissing(const std::string& path) override {
        if (::mkdir(path.c_str(), 0755) != 0 && errno != EEXIST)
            return Status::IOError(ErrnoMsg("mkdir: " + path));
        return Status::OK();
    }

    // 功能: 枚举目录直接子项（文件名），写入 *result（先清空）。
    Status GetChildren(const std::string& dir,
                       std::vector<std::string>* result) override {
        DIR* d = ::opendir(dir.c_str());
        if (!d) return Status::IOError(ErrnoMsg("opendir: " + dir));
        result->clear();
        // PL-D4: readdir 返回 nullptr 既可能是枚举结束也可能是错误（EBADF/
        //   EIO 等），必须用 errno 区分（POSIX 契约：调用前清零，返回 nullptr
        //   后 errno 非零即错误）。吞错会把不完整列表当完整——恢复/清理路径
        //   据此误判文件缺失。错误时清空输出，调用方不得消费部分列表。
        Status st = Status::OK();
        for (;;) {
            errno = 0;
            struct dirent* entry = ::readdir(d);
            if (entry == nullptr) {
                if (errno != 0) {
                    st = Status::IOError(ErrnoMsg("readdir: " + dir));
                    result->clear();
                }
                break;
            }
            const char* name = entry->d_name;
            if (std::strcmp(name, ".") == 0 || std::strcmp(name, "..") == 0)
                continue;
            result->push_back(name);
        }
        ::closedir(d);
        return st;
    }

    // 功能: 持久化目录元数据，确保 rename/mkdir 的目录项掉电不丢
    //   （CURRENT/MANIFEST 崩溃一致性的必要条件）。
    // 原理: 目录本身也是文件，fsync 目录 fd 才会把目录项变更刷到盘；
    //   只 fsync 文件本体不覆盖「文件名出现在目录里」这件事。
    Status SyncDir(const std::string& dir) override {
        // Linux: open(O_DIRECTORY) + fsync，保证 rename/mkdir 持久化
        int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
        if (fd < 0) return Status::IOError(ErrnoMsg("open dir: " + dir));
        int ret = ::fsync(fd);
        ::close(fd);
        if (ret != 0) return Status::IOError(ErrnoMsg("fsync dir: " + dir));
        return Status::OK();
    }

    // 功能: 打开可追加文件（不存在则创建，保留现有内容）。
    // 注意: 不带 O_APPEND（见函数体内说明）——写入走 pwrite 显式偏移，
    //   AppendAt 承诺按给定偏移覆盖写；初始 offset_ 由 fstat 取得。
    Status NewAppendableFile(const std::string& path,
        std::unique_ptr<WritableFile>* result) override {
        // Do not use O_APPEND here: Linux pwrite() on an O_APPEND fd
        // appends at EOF even when an explicit offset is supplied. WritableFile
        // promises AppendAt(offset) overwrite semantics; upper layers serialize
        // Append on a shared appendable handle and maintain offset_ themselves.
        int fd = ::open(path.c_str(),
            port::kOpenReadWriteCreate,
            port::kDefaultFileMode);
        if (fd < 0)
            return Status::IOError(ErrnoMsg("open for append: " + path));
        *result = std::make_unique<PosixWritableFile>(fd);
        return Status::OK();
    }

    // 功能: 获取 DB 目录的进程间互斥锁（LOCK 文件），防止双进程写同一库。
    // ★ 进程间互斥锁：fcntl(F_SETLK) 写锁，非阻塞——已被占用立即失败。
    // 句柄编码成 fd + 1，避免 fd == 0 被误判成"未加锁"（nullptr）。
    Status LockFile(const std::string& path, void** handle) override {
        if (!handle) return Status::InvalidArgument("null lock handle output");
        *handle = nullptr;
        int fd = ::open(path.c_str(), O_RDWR | O_CREAT, port::kDefaultFileMode);
        if (fd < 0) return Status::IOError(ErrnoMsg("open lock file: " + path));

        struct flock fl{};
        fl.l_type = F_WRLCK;
        fl.l_whence = SEEK_SET;
        fl.l_start = 0;
        fl.l_len = 0;   // 锁整个文件
        // 分支: 加锁失败（含已被占用）→ 关 fd、恢复 errno 后上报。
        if (::fcntl(fd, F_SETLK, &fl) == -1) {
            int saved = errno;
            ::close(fd);
            errno = saved;
            return Status::IOError(ErrnoMsg("fcntl(F_SETLK): " + path));
        }
        *handle = reinterpret_cast<void*>(static_cast<intptr_t>(fd) + 1);
        return Status::OK();
    }

    // 功能: 释放 LockFile 的锁并关闭 fd（句柄解码回 fd = handle - 1）。
    // 注意: 解锁与 close 都执行；两步失败分别上报，errno 先存后恢复。
    Status UnlockFile(void* handle) override {
        if (!handle) return Status::InvalidArgument("null lock handle");
        int fd = static_cast<int>(reinterpret_cast<intptr_t>(handle) - 1);
        struct flock fl{};
        fl.l_type = F_UNLCK;
        fl.l_whence = SEEK_SET;
        fl.l_start = 0;
        fl.l_len = 0;
        int ret = ::fcntl(fd, F_SETLK, &fl);
        int saved = errno;
        int closed = ::close(fd);
        if (ret == -1) {
            errno = saved;
            return Status::IOError(ErrnoMsg("fcntl(F_UNLCK)"));
        }
        if (closed != 0) return Status::IOError(ErrnoMsg("close lock file"));
        return Status::OK();
    }

    // ★ B.4: 硬链接（检查点 SST 共享底层数据）。link(2) 参数顺序是
    //   「现有文件在前、新链接在后」。同文件系统内 O(1)；跨设备（EXDEV）、
    //   文件系统不支持（EPERM/EOPNOTSUPP/ENOSYS）、目标已存在（EEXIST）等
    //   失败一律 IOError，由 DB::CreateCheckpoint 回退基类 CopyFile 复制。
    //   unlink 对硬链接只减引用计数，另一链接数据不受影响。
    //   CopyFile 不覆盖：基类通用读写复制已足够（回退路径非热路径）。
    Status LinkFile(const std::string& src, const std::string& dst) override {
        if (::link(src.c_str(), dst.c_str()) != 0)
            return Status::IOError(ErrnoMsg("link: " + src + " -> " + dst));
        return Status::OK();
    }
};

} // namespace

// ============================================================================
// Default()：全局单例，进程生命周期内不变。
// 分支: 测试注入（DefaultForTesting）优先，供故障注入/替换文件系统。
// 线程安全: magic static 初始化线程安全；PosixFileSystem 无状态可并发。
// ============================================================================
FileSystem* FileSystem::Default() {
    if (auto* override = DefaultForTesting()) return override;
    static PosixFileSystem fs;
    return &fs;
}

} // namespace lsm