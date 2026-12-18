// ============================================================================
// 文件: include/lsm/env.h
// 模块: 平台无关的文件系统与 I/O 抽象
// 职责: 定义 WritableFile / RandomAccessFile / FileSystem 三个接口，
//       主框架的所有文件与目录操作都经由它们下发到平台实现。
//
// 设计要点:
//   - 主框架（DB、Compaction、VersionSet、WAL、SSTable）只依赖此接口；
//     各平台实现文件（env_posix.cpp / env_win.cpp）互不污染。
//   - 源码中零平台 #ifdef；平台判断只在 port/port.h 和 CMakeLists.txt。
//   - RenameFile 必须原子（MANIFEST 的 CURRENT 切换依赖此语义）。
//   - Flush 是"交给内核"语义（两平台均为轻量/无操作）；持久化必须走 Sync。
//   - 对标 LevelDB port/ 与 RocksDB Env/FileSystem 分离方案。
// 性能相关: Sync = fdatasync/FlushFileBuffers，是 sync_wal=true 时的吞吐瓶颈；
//           Windows 读路径可选 OVERLAPPED 无锁并发读（LSM_WIN_LOCKFREE_READ=1，
//           在 env_win.cpp 内读取；=0 保留旧加锁路径作 A/B 对照与回退保险）。
// 注意事项: 测量陷阱——WSL /mnt/c 的 fdatasync≈2µs（9p 不落真盘），
//           性能结论必须在原生文件系统上得出。
// ============================================================================
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include "lsm/slice.h"
#include "lsm/status.h"

namespace lsm {

    // ============================================================================
    // WritableFile：顺序追加写。WAL 和 TableBuilder 用。
    //
    // 生命周期：NewWritableFile 成功后由调用方管理；析构时自动关闭 fd/HANDLE。
    // 语义：Append 追加到当前末尾；AppendAt 在指定 offset 写入（覆盖）。
    // ============================================================================
    class WritableFile {
    public:
        virtual ~WritableFile() = default;
        // 功能: 追加 data 到当前逻辑末尾并推进内部 offset。
        // 参数: data 待写字节（Slice 不拷贝，调用期内须有效）。返回: I/O 状态。
        // 线程安全: Windows 实现内部加锁可并发；POSIX 实现无锁，
        //           同一对象的并发 Append 由上层（WAL 组提交锁）串行化。
        virtual Status Append(const Slice& data) = 0;
        // 功能: 在指定 offset 写入（覆盖语义，pwrite/WriteFile 等价）。
        // 参数: offset 绝对字节偏移。写越过旧末尾时内部 offset 取最大值。
        virtual Status AppendAt(const Slice& data, uint64_t offset) = 0;
        // 功能: "字节已交给底层文件"语义，不保证落盘。两平台实现均为无操作：
        // POSIX pwrite 返回即进内核；Windows 同步 WriteFile 返回即满足。
        // 注意: 不能实现成 Sync()——会把轻量排空放大成 fsync 风暴。
        // 全库唯一调用点是 WAL Reset 的缓冲排空。持久化必须走 Sync()。
        virtual Status Flush() = 0;
        // 功能: 强制落盘（fdatasync / FlushFileBuffers），返回即持久。
        // sync_wal=true 时每批一次，是磁盘受限的吞吐上限来源。
        virtual Status Sync() = 0;
        // 功能: 告知后续追加的预分配粒度（字节）。0 = 不预分配。默认忽略。
        // 不改变逻辑长度，只让文件系统提前留出盘区，缩短 fsync 的元数据成本。
        virtual void SetPreallocation(size_t bytes) { (void)bytes; }
        // 功能: 保证 [offset, offset+len) 的盘区尽量已经留出。失败不致命，调用方可继续写。
        virtual Status PrepareWrite(uint64_t offset, size_t len) {
            (void)offset; (void)len;
            return Status::OK();
        }
        // 功能: 当前逻辑文件长度（字节）。
        virtual uint64_t Size() const = 0;
    };

    // ============================================================================
    // RandomAccessFile：随机位置读。TableReader 和 WAL Recover 用。
    //
    // 语义：Read 从 offset 读最多 n 字节。如果读到文件末尾不足 n，
    //       result 指向实际读到的数据，Status 仍是 OK。
    // ============================================================================
    class RandomAccessFile {
    public:
        virtual ~RandomAccessFile() = default;
        // 功能: 从 offset 读最多 n 字节到 scratch，result 指向实际读到的区间。
        // 参数: offset 绝对偏移（字节）；n 期望字节数；result 出参 Slice
        //       （指向 scratch，无拷贝）；scratch 调用方缓冲（≥ n 字节）。
        // 返回: OK（含短读/EOF，看 result.size()）或 IOError。
        // 线程安全: POSIX pread 无共享偏移天然可并发；Windows 默认路径内部
        //           加锁，LSM_WIN_LOCKFREE_READ=1 时用 OVERLAPPED 去锁并发读。
        virtual Status Read(uint64_t offset, size_t n,
            Slice* result, char* scratch) const = 0;
        // 功能: 打开时确定的文件长度（字节；只读文件不会变）。
        virtual uint64_t Size() const = 0;

        // ★ 返回原生句柄：POSIX 是 fd，Windows 是 HANDLE。
        // 只被 AsyncIOBackend 的平台实现调用；主框架不直接调用。
        virtual void* NativeHandle() const = 0;
    };

    // ============================================================================
    // FileSystem：文件与目录操作。主框架的所有路径操作都走这里。
    //
    // RenameFile 必须是原子的（MANIFEST 切换依赖此语义）。
    // SyncDir 在 POSIX 上执行 fsync(dirfd)；Windows 尝试 FlushFileBuffers(dir_handle)，
    // 若底层明确报告 ERROR_INVALID_FUNCTION / ERROR_NOT_SUPPORTED，则按平台能力
    // best-effort 返回 OK。Windows 的成功返回不能一概解释为等价于 POSIX 目录 fsync；
    // 权限拒绝、目录句柄打开失败及其它 I/O 错误必须传播，不能伪装成持久化成功。
    // ============================================================================
    // 实现均为无状态单例（或测试替身），各方法可多线程并发调用。
    class FileSystem {
    public:
        virtual ~FileSystem() = default;

        // 功能: 创建/截断打开可写文件（CREATE_ALWAYS / O_TRUNC）。
        // 注意: 会清空同名旧文件；WAL/MANIFEST 追加请用 NewAppendableFile。
        virtual Status NewWritableFile(const std::string& path,
            std::unique_ptr<WritableFile>* result) = 0;
        // 功能: 打开只读随机访问文件，记录打开时长度。不存在返回 IOError。
        virtual Status NewRandomAccessFile(const std::string& path,
            std::unique_ptr<RandomAccessFile>* result) = 0;

        // 功能: 存在性检查。返回 OK=存在 / NotFound=不存在 / IOError=其他错误。
        virtual Status FileExists(const std::string& path) = 0;
        // 功能: 查询文件长度。参数: size 出参（字节）。
        virtual Status GetFileSize(const std::string& path, uint64_t* size) = 0;
        // 功能: 删除文件。不存在返回 NotFound（调用方通常容忍）。
        virtual Status DeleteFile(const std::string& path) = 0;
        // 功能: 截断到 size 字节（WAL 恢复时裁掉尾部残缺记录）。
        virtual Status TruncateFile(const std::string& path, uint64_t size) = 0;
        // 功能: 原子重命名（同一文件系统内）。MANIFEST 的 CURRENT 原子切换
        // 依赖此语义；跨文件系统不保证。
        virtual Status RenameFile(const std::string& src,
            const std::string& dst) = 0;

        // 功能: 目录不存在则创建（已存在返回 OK）。不递归建多级。
        virtual Status CreateDirIfMissing(const std::string& path) = 0;
        // 功能: 列出目录直接子项名（不含 . / ..）。出参 result 覆盖写入。
        virtual Status GetChildren(const std::string& dir,
            std::vector<std::string>* result) = 0;
        // 功能: 请求持久化目录项。POSIX 使用 fsync(dirfd)；Windows 受文件系统
        //   对目录 FlushFileBuffers 的支持限制，见上方平台能力契约。
        // 新建 WAL/SST、rename 之后必须调用；调用成功不代表两平台保证完全相同。
        virtual Status SyncDir(const std::string& dir) = 0;

        // ★ 追加打开：不截断已有内容，不存在则创建，内部 offset 初始化为现有长度。
        //   用于 WAL 和 MANIFEST 追加。POSIX 不使用 O_APPEND——Linux pwrite
        //   在 O_APPEND fd 上会忽略显式偏移，破坏 AppendAt 覆盖语义；Windows
        //   使用 OPEN_ALWAYS。写入偏移由调用方维护。
        virtual Status NewAppendableFile(const std::string& path,
            std::unique_ptr<WritableFile>* result) = 0;

        // ★ 耐久创建（Q1）：以「临时名创建 + 原子 rename」在 path 处创建新的空写文件。
        // 与 NewAppendableFile 的关键差异：目标文件经 rename 原子发布，Windows 下
        //   rename 携带 MOVEFILE_WRITE_THROUGH，使最终文件名的目录项在返回前落盘——
        //   这是新建 WAL/MANIFEST 文件「掉电后文件名仍存在」的关键，弥补 NTFS 目录
        //   FlushFileBuffers 不支持（SyncDir best-effort）的能力缺口。
        //   POSIX 下 rename 原子但目录项持久仍需调用方随后 SyncDir（WAL/MANIFEST
        //   创建点已如此，因此本原语不重复 SyncDir，避免预建多段时 N 次目录 fsync）。
        // 参数: replace_existing=false 目标已存在则报错（fail-closed，用于 MANIFEST/
        //   WAL 代际段 0——fresh 号不应已存在）；true 允许替换「空」文件（WAL 预建段
        //   复用崩溃残留的空孤儿，非空仍拒绝，防静默丢数据）。
        // 返回: 可追加写句柄（指向最终名）。默认实现组合既有原语，任何 FileSystem
        //   （含故障注入装饰器）天然可用，且故障注入对组合操作生效。
        virtual Status CreateFileDurable(const std::string& path,
            std::unique_ptr<WritableFile>* result, bool replace_existing = false) {
            if (!result)
                return Status::InvalidArgument("null result for durable create");
            result->reset();
            Status exists = FileExists(path);
            if (exists.ok()) {
                if (!replace_existing)
                    return Status::IOError(
                        "durable create: file already exists: " + path);
                uint64_t sz = 0;
                Status gs = GetFileSize(path, &sz);
                if (!gs.ok()) return gs;
                if (sz != 0)
                    return Status::Corruption(
                        "durable create: refusing to replace non-empty file: " +
                        path);
            }
            else if (!exists.IsNotFound()) {
                return exists;
            }
            // 同目录临时名（原子 rename 要求同目录）。空文件无需先 Sync——
            // rename 的目录项持久（Windows MOVEFILE_WRITE_THROUGH / POSIX 后续
            // SyncDir）已覆盖「文件名出现」这件事，且空文件无数据可刷。
            const std::string tmp = path + ".tmp";
            std::unique_ptr<WritableFile> f;
            Status st = NewWritableFile(tmp, &f);
            if (!st.ok()) return st;
            f.reset();  // 关句柄后再 rename
            st = RenameFile(tmp, path);
            if (!st.ok()) {
                (void)DeleteFile(tmp);
                return st;
            }
            return NewAppendableFile(path, result);
        }

        // ★ 进程间互斥锁：同一个 db_path 只允许一个 DB 实例持有。
        // POSIX 用 fcntl(F_SETLK) 写锁，Windows 用 LockFileEx 独占锁。
        // 成功时 *handle 保存平台句柄（POSIX 是 fd，Windows 是 HANDLE），
        // 由 UnlockFile 释放。已被他人持有时返回 IOError，不阻塞等待。
        //
        // 给出默认实现而非纯虚：测试替身只需覆盖自己关心的接口。
        virtual Status LockFile(const std::string& path, void** handle) {
            (void)path; (void)handle;
            return Status::IOError("LockFile is not implemented by this FileSystem");
        }
        // 功能: 释放 LockFile 取得的句柄。参数: handle 平台句柄（fd/HANDLE）。
        // 默认实现同样返回 IOError；测试替身可不覆盖。
        virtual Status UnlockFile(void* handle) {
            (void)handle;
            return Status::IOError("UnlockFile is not implemented by this FileSystem");
        }

        // ★ B.4 检查点原语：为 src 在 dst 建一个硬链接（同一底层数据、两个目录项）。
        // 语义: 任一链接被删除只移除该目录项，另一链接的数据不受影响——主库
        //   compaction/孤儿清理删除 SST 后，检查点链接仍完整可读。
        // 失败: 跨卷/文件系统不支持硬链接/目标已存在等一律返回 IOError；
        //   调用方（DB::CreateCheckpoint）负责回退到 CopyFile 全量复制。
        // 默认实现返回 IOError（仿 LockFile 先例）：测试替身可不覆盖，
        //   检查点自动走复制回退路径。
        virtual Status LinkFile(const std::string& src, const std::string& dst) {
            (void)src; (void)dst;
            return Status::IOError("LinkFile is not implemented by this FileSystem");
        }
        // ★ B.4 检查点原语：把 src 全量复制为 dst（目标已存在则覆盖）。
        // 默认实现: 走本接口的读写原语分块拷贝（1MiB 缓冲）+ Sync，任何
        //   FileSystem（含测试替身）天然可用，且读写故障注入对复制生效。
        //   平台可覆盖为更高效的系统调用（如 Win32 CopyFileW）。
        virtual Status CopyFile(const std::string& src, const std::string& dst) {
            std::unique_ptr<RandomAccessFile> in;
            Status st = NewRandomAccessFile(src, &in);
            if (!st.ok()) return st;
            std::unique_ptr<WritableFile> out;
            st = NewWritableFile(dst, &out);
            if (!st.ok()) return st;
            const uint64_t total = in->Size();
            constexpr size_t kChunk = 1u << 20;  // 1MiB：兼顾系统调用次数与栈外缓冲
            std::vector<char> buf(kChunk);
            // 循环: 从偏移 0 顺序读到文件末尾；短读按 EOF 处理（size 恒定）。
            for (uint64_t offset = 0; offset < total;) {
                const size_t want = static_cast<size_t>(
                    (total - offset) < kChunk ? (total - offset) : kChunk);
                Slice piece;
                st = in->Read(offset, want, &piece, buf.data());
                if (!st.ok()) return st;
                if (piece.size() == 0) break;  // EOF（正常不会早于 total）
                st = out->Append(piece);
                if (!st.ok()) return st;
                offset += piece.size();
            }
            return out->Sync();
        }

        // 功能: 全局单例。平台实现各自提供（函数内 static，进程生命周期不变）。
        // 优先返回测试覆盖指针；无覆盖时返回平台单例。可并发。
        static FileSystem* Default();

        // 功能: 注入测试替身，返回旧指针（nullptr 恢复默认）。
        // acq_rel exchange：保证替身的构造对后续 Default() 读者可见。
        // 仅测试在单线程 setup/teardown 阶段调用。
        static FileSystem* SetDefaultForTesting(FileSystem* file_system) noexcept {
            return test_override_.exchange(file_system, std::memory_order_acq_rel);
        }

        // 功能: 读当前测试覆盖指针。acquire 与上面的 release 配对。可并发。
        static FileSystem* DefaultForTesting() noexcept {
            return test_override_.load(std::memory_order_acquire);
        }

    private:
        // 测试覆盖指针；nullptr=用平台单例。atomic：Default() 每次调用都读它。
        static inline std::atomic<FileSystem*> test_override_{ nullptr };
    };

} // namespace lsm
