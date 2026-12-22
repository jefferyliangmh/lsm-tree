// ============================================================================
// 文件: src/sstable.cpp
// 模块: SSTable 构建与读取
// 职责: TableBuilder 顺序写出不可变 SST 文件；TableReader 提供点查（Bloom +
//       索引二分 + 块内 Seek）、顺序迭代器、批量并行打开与数据块预取。
//
// 设计要点（磁盘格式，禁止改动，test_p1 逐字节守护）:
//   - 文件布局: [DataBlock 0..N-1][可选 Meta payload+trailer][Bloom][Index][Footer 44B]
//     DataBlock 与新格式 Meta block 尾随 kBlockTrailerSize=5 字节 trailer：
//     1B 压缩类型（0=不压缩,1=LZ4,2=Zstd）+ 4B crc32c（小端）。
//     Index 每项: u32 klen | u64 block_offset | u64 block_size | ikey。
//     Footer 44B：u64 index_off | index_size | bloom_off | bloom_size |
//     u32 kSSTMagic=0x4c534d53（ASCII "LSMS" 小端）| u32 meta_off | u32 meta_size（原 8B 保留区）。
//   - 构建: BlockBuilder 块缓冲攒到 block_size 才落盘；P1-1 用户态写缓冲
//     （BufferedWritableFile）把块体+trailer 的小写聚合，减少系统调用。
//   - 读取: ReadBlock 先查分片 LRU cache，命中免 I/O；未命中读盘校验 CRC 后
//     Insert(eager=true) 同锁构造句柄。PrefetchDataBlocks 用默认 eager=false
//     惰性缓存原始字节（预取可能用不上，避免无用 Block 构造），借异步批量
//     I/O 把顺序扫描的随机读转成批量顺序读。
//   - Recover 用 OpenBatch 四阶段并行打开全部 SST（stat 预检 → 批量读
//     footer → 批量读 bloom+index → 内存构造），后端不可用时回退逐个 Open。
// 性能相关: 块大小决定读放大粒度；Bloom 拦截不存在的 key，避免无效磁盘读；
//   cache 命中路径无磁盘 I/O，是点查延迟核心。
// 注意事项: SST 一旦 Finish 即不可变；所有读接口 const 可并发（底层
//   RandomAccessFile 需支持并发 pread）；损坏一律报 Corruption 不静默。
// ============================================================================
#include "lsm/sstable.h"
#include "lsm/async_io.h"
#include "lsm/buffered_writable_file.h"
#include "lsm/rate_limiter.h"
#include "lsm/crc32c.h"
#include "lsm/env.h"
#include "lsm/metrics.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>

// ============================================================================
// mmap 随机访问文件——跨平台实现
// Windows：CreateFileMapping + MapViewOfFile
// Linux/POSIX：mmap + madvise(MADV_RANDOM)
// 用途: SST 文件内存映射读取，OS page cache 自动管理，访问无系统调用开销。
// ============================================================================
#if defined(_WIN32)
#  ifndef WIN32_LEAN_AND_MEAN
#    define WIN32_LEAN_AND_MEAN
#  endif
#  include <windows.h>
#else
#  include <sys/mman.h>
#  include <sys/stat.h>
#  include <fcntl.h>
#  include <unistd.h>
#endif

namespace lsm {

// mmap 包装类: 实现 RandomAccessFile 接口，Read 从映射区域 memcpy 到 scratch。
// 虽然有 memcpy，但省了 pread/ReadFile 系统调用——对 cache miss 小块读取，
// 系统调用开销(~1-3µs)远大于 memcpy 64B(~5ns)。
// 对 cache hit 场景（OS page cache 已有数据），mmap 访问是纯用户态内存操作。
class MmapRandomAccessFile : public RandomAccessFile {
public:
    MmapRandomAccessFile(const std::string& path, uint64_t file_size)
        : file_size_(file_size) {
#ifdef _WIN32
        // Windows: 打开文件句柄 → CreateFileMapping → MapViewOfFile
        // FILE_SHARE_DELETE: 允许 compaction 删除仍被 mmap 引用的 SST 文件
        //   （Windows 10 1607+ 支持；旧版本忽略此标志，回退到延迟删除）
        handle_ = ::CreateFileA(path.c_str(), GENERIC_READ,
            FILE_SHARE_READ | FILE_SHARE_DELETE,
            nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (handle_ == INVALID_HANDLE_VALUE) { handle_ = nullptr; return; }
        map_handle_ = ::CreateFileMappingA(handle_, nullptr, PAGE_READONLY,
            0, 0, nullptr);
        if (!map_handle_) {
            ::CloseHandle(handle_);
            handle_ = nullptr;
            return;
        }
        base_ = static_cast<const char*>(
            ::MapViewOfFile(map_handle_, FILE_MAP_READ, 0, 0, 0));
        if (!base_) {
            ::CloseHandle(map_handle_);
            ::CloseHandle(handle_);
            handle_ = nullptr;
            map_handle_ = nullptr;
        }
#else
        // Linux/POSIX：open → fstat → mmap
        fd_ = ::open(path.c_str(), O_RDONLY);
        if (fd_ < 0) { fd_ = -1; return; }
        if (file_size == 0) {
            struct stat st;
            if (::fstat(fd_, &st) == 0) file_size_ = st.st_size;
        }
        if (file_size_ > 0) {
            base_ = static_cast<const char*>(
                ::mmap(nullptr, file_size_, PROT_READ, MAP_PRIVATE, fd_, 0));
            if (base_ == MAP_FAILED) {
                base_ = nullptr;
                ::close(fd_);
                fd_ = -1;
                return;
            }
            // 随机访问模式: 不要预读，减少 page fault 时的多余预读
            ::madvise(reinterpret_cast<void*>(const_cast<char*>(base_)),
                file_size_, MADV_RANDOM);
        }
#endif
    }

    ~MmapRandomAccessFile() override {
#ifdef _WIN32
        if (base_) ::UnmapViewOfFile(base_);
        if (map_handle_) ::CloseHandle(map_handle_);
        if (handle_) ::CloseHandle(handle_);
#else
        if (base_) ::munmap(const_cast<char*>(base_), file_size_);
        if (fd_ >= 0) ::close(fd_);
#endif
    }

    // 不可拷贝（持有 OS 资源）
    MmapRandomAccessFile(const MmapRandomAccessFile&) = delete;
    MmapRandomAccessFile& operator=(const MmapRandomAccessFile&) = delete;

    Status Read(uint64_t offset, size_t n, Slice* result,
        char* scratch) const override {
        if (!base_) return Status::IOError("mmap not initialized");
        // 防溢出：与 InRange 同一口径，用减法比较避免 offset+n 回绕绕过校验。
        if (offset > file_size_) {
            n = 0;
        } else if (n > file_size_ - offset) {
            n = static_cast<size_t>(file_size_ - offset);
        }
        if (n == 0) { *result = Slice(); return Status::OK(); }
        // 从映射区域拷贝到 scratch（保持接口兼容）
        // 对 OS page cache 命中的块，这是纯内存操作无系统调用
        std::memcpy(scratch, base_ + offset, n);
        *result = Slice(scratch, n);
        return Status::OK();
    }

    uint64_t Size() const override { return file_size_; }

    // 返回原生句柄（mmap 文件不需要异步 I/O，返回 nullptr）
    void* NativeHandle() const override { return nullptr; }

    bool Valid() const { return base_ != nullptr; }

private:
    const char* base_ = nullptr;
    uint64_t file_size_;
#ifdef _WIN32
    HANDLE handle_ = nullptr;
    HANDLE map_handle_ = nullptr;
#else
    int fd_ = -1;
#endif
};

// Direct I/O 随机访问文件——绕过 OS page cache。
// Windows：FILE_FLAG_NO_BUFFERING；Linux：O_DIRECT。
// 读按扇区对齐（kAlign=4096）：偏移向下对齐、大小向上对齐，读后拷贝到 scratch。
// 打开失败或对齐缓冲分配失败时 Valid()=false，调用方回退普通 pread/ReadFile。
class DirectIORandomAccessFile : public RandomAccessFile {
public:
    static constexpr size_t kAlign = 4096;

    DirectIORandomAccessFile(const std::string& path, uint64_t file_size)
        : file_size_(file_size) {
#ifdef _WIN32
        handle_ = ::CreateFileA(path.c_str(), GENERIC_READ,
            FILE_SHARE_READ | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_NO_BUFFERING, nullptr);
        if (handle_ == INVALID_HANDLE_VALUE) { handle_ = nullptr; return; }
#else
        fd_ = ::open(path.c_str(), O_RDONLY | O_DIRECT);
        if (fd_ < 0) { fd_ = -1; return; }
#endif
    }

    ~DirectIORandomAccessFile() override {
#ifdef _WIN32
        if (handle_) ::CloseHandle(handle_);
#else
        if (fd_ >= 0) ::close(fd_);
#endif
        if (buf_) FreeAlign(buf_);
    }

    DirectIORandomAccessFile(const DirectIORandomAccessFile&) = delete;
    DirectIORandomAccessFile& operator=(const DirectIORandomAccessFile&) = delete;

    Status Read(uint64_t offset, size_t n, Slice* result, char* scratch) const override {
        if (!handle_valid()) return Status::IOError("direct io not initialized");
        if (offset >= file_size_) { *result = Slice(); return Status::OK(); }
        if (n > file_size_ - offset) n = static_cast<size_t>(file_size_ - offset);
        if (n == 0) { *result = Slice(); return Status::OK(); }
        // 对齐区间 [align_off, align_end)，end 对齐到 kAlign 但不超过文件尾。
        const uint64_t align_off = offset / kAlign * kAlign;
        uint64_t align_end = (offset + n + kAlign - 1) / kAlign * kAlign;
        if (align_end > file_size_) align_end = (file_size_ + kAlign - 1) / kAlign * kAlign;
        const size_t align_n = static_cast<size_t>(align_end - align_off);
        // 对齐缓冲按需增长（复用，避免每读一次分配）。
        if (align_n > buf_cap_) {
            if (buf_) FreeAlign(buf_);
            buf_ = AllocAlign(align_n, kAlign);
            if (!buf_) return Status::IOError("direct io buffer alloc failed");
            buf_cap_ = align_n;
        }
        size_t got = 0;
#ifdef _WIN32
        OVERLAPPED ov{};
        ov.Offset = static_cast<DWORD>(align_off);
        ov.OffsetHigh = static_cast<DWORD>(align_off >> 32);
        DWORD read = 0;
        if (!::ReadFile(handle_, buf_, static_cast<DWORD>(align_n), &read, &ov))
            return Status::IOError("direct io ReadFile failed");
        got = read;
#else
        ssize_t r = ::pread(fd_, buf_, align_n, static_cast<off_t>(align_off));
        if (r < 0) return Status::IOError("direct io pread failed");
        got = static_cast<size_t>(r);
#endif
        const size_t skip = static_cast<size_t>(offset - align_off);
        const size_t copy = got > skip ? std::min(n, got - skip) : 0;
        std::memcpy(scratch, buf_ + skip, copy);
        *result = Slice(scratch, copy);
        return Status::OK();
    }

    uint64_t Size() const override { return file_size_; }
    void* NativeHandle() const override { return nullptr; }  // 不支持异步 I/O
    bool Valid() const { return handle_valid(); }

private:
    bool handle_valid() const noexcept {
#ifdef _WIN32
        return handle_ != nullptr;
#else
        return fd_ >= 0;
#endif
    }
    static char* AllocAlign(size_t size, size_t align) {
#ifdef _WIN32
        return static_cast<char*>(::_aligned_malloc(size, align));
#else
        void* p = nullptr;
        if (::posix_memalign(&p, align, size) != 0) return nullptr;
        return static_cast<char*>(p);
#endif
    }
    static void FreeAlign(char* p) {
#ifdef _WIN32
        ::_aligned_free(p);
#else
        std::free(p);
#endif
    }

    mutable char* buf_ = nullptr;      // 对齐读缓冲
    mutable size_t buf_cap_ = 0;       // 缓冲容量
    uint64_t file_size_;
#ifdef _WIN32
    HANDLE handle_ = nullptr;
#else
    int fd_ = -1;
#endif
};


    // 防溢出的范围检查
    // 功能: 判断 [off, off+size) 是否落在 [0, limit] 内。
    // 原理: 写成减法比较（size <= limit-off）而非 off+size<=limit，
    //   避免损坏元数据里的大数相加回绕绕过校验。所有磁盘偏移校验共用。
    static inline bool InRange(uint64_t off, uint64_t size, uint64_t limit) {
        return off <= limit && size <= limit - off;
    }

    // 从文件名解析 file_number：".../123.sst" → 123
    // 功能: 取路径最后一段去掉扩展名的数字作为文件号（block cache 键的一部分）。
    // 返回: 解析失败返回 0（非编号文件），不抛异常。线程安全: 纯函数。
    static uint64_t ParseFileNumberFromPath(const std::string& path) {
        size_t slash = path.find_last_of('/');
        size_t dot = path.find_last_of('.');
        if (slash == std::string::npos || dot == std::string::npos || dot <= slash)
            return 0;
        try {
            return std::stoull(path.substr(slash + 1, dot - slash - 1));
        }
        catch (...) {
            return 0;
        }
    }

    // ============================================================================
    // TableBuilder（SST 构建器）
    // ============================================================================

    // 功能: 创建目标 SST 文件并初始化块缓冲与 Bloom 构建器。
    // 参数: path 输出文件路径；opt 块大小/重启间隔/Bloom 位数/写缓冲等配置。
    // 线程安全: 每个 builder 仅由一个构建线程使用（flush/compaction 可各建各的）。
    // 注意: 打开失败记录到 error_，后续 Add 变空操作、Finish 返回该错误，
    //   调用方必须检查 Finish 的返回值而不是假设成功。
    TableBuilder::TableBuilder(const std::string& path, const Options& opt)
        : path_(path), opt_(opt),
        compression_(opt.compression),   // C.5: 从 Options 取压缩类型
        data_block_(opt.block_restart_interval),
        bloom_(opt.bloom_bits_per_key) {
        Status st = FileSystem::Default()->NewWritableFile(path, &file_);
        if (!st.ok()) { error_ = st; return; }
        // P1-1：开启写缓冲后，块体 + 5 字节 trailer 等小写入先在用户态聚合，
        // 一个 2MiB SST 的系统调用次数从约 1500 降到约 32。
        // 磁盘字节序列不变：缓冲只改变下发时机，不改变内容与顺序。
        // 分支: write_buffer_bytes=0 时保持原直写路径（A/B 对照与回退保险）。
        if (opt.write_buffer_bytes > 0)
            file_ = std::make_unique<BufferedWritableFile>(std::move(file_),
                opt.write_buffer_bytes);
    }

    TableBuilder::~TableBuilder() = default;

    // 功能: 追加一条 internal key/value 到当前数据块缓冲；攒满 block_size 落盘。
    // 原理: 块缓冲把大量小记录聚合成 ~block_size 的整块写，配合写缓冲进一步
    //   减少系统调用；key 必须按 internal key 序（user_key 升序、seq 降序）
    //   递增传入，由调用方（memtable 迭代器 / compaction 归并）保证。
    // 参数: ikey 完整 internal key（≥8 字节）；value 值或删除标记载荷。
    // 返回: 无；错误累积到 error_（粘滞），后续 Add 全部空操作。
    // 线程安全: 仅构建线程单线程调用。
    void TableBuilder::AddRangeTombstone(const std::string& begin,
        const std::string& end, uint64_t seq) {
        meta_.AddRangeTombstone({ begin, end, seq });
    }
    void TableBuilder::AddMergeOperand(const std::string& key,
        const std::string& operand, uint64_t seq) {
        meta_.AddMergeOperand({ key, operand, seq });
    }

    void TableBuilder::Add(const Slice& ikey, const Slice& value) {
        // 分支: 文件未开或此前已出错 → 粘滞错误态，不再写任何字节。
        if (!file_ || !error_.ok()) return;

        // 分支: internal key 至少含 8 字节 seq/type tag，非法输入直接报错。
        if (ikey.size() < 8) {
            error_ = Status::InvalidArgument("internal key too short");
            return;
        }

        // 分支: 新块首条记录 → 记住 first key（索引项用块首 key 定位）。
        if (data_block_.Empty()) {
            pending_first_key_.assign(ikey.data(), ikey.size());
        }
        data_block_.Add(ikey, value);

        // 分支: 启用 Bloom 时的 key 处理。
        //   - kLearnedBloom：LRNB 包装需要整表 user key 连续副本 + spans
        //     （WrapLearnedBloom 输入），保留累积路径；
        //   - kStandardBloom / kAdaptiveBloom：逐 key 哈希（HashOne ≡
        //     HashBatch 单 key 包装，位图逐字节一致）。原实现统一累积
        //     bloom_key_buffer_（整表 key 副本）+ 每条 push_back，Finish 再
        //     批量哈希——实测跳 bloom 写吞吐 +13%，即累积开销 > AVX2 批量收益。
        if (opt_.use_bloom) {
            if (opt_.filter_kind == FilterKind::kLearnedBloom) {
                Slice uk = UserKeyOf(ikey);
                bloom_key_offsets_.push_back({ bloom_key_buffer_.size(), uk.size() });
                bloom_key_buffer_.append(uk.data(), uk.size());
            } else {
                bloom_.Add(UserKeyOf(ikey));
            }
        }

        ++entries_;

        // 分支: 估算块大小达到 block_size → 切块落盘（块是读/缓存最小单位）。
        if (data_block_.CurrentSizeEstimate() >= opt_.block_size) {
            Status st = FlushDataBlock();
            if (!st.ok()) error_ = st;
        }
    }

    // 功能: 把当前块缓冲定型为「块体 + 5B trailer」写到文件当前偏移，
    //       登记索引项后重置缓冲。
    // 原理: trailer = 1B 压缩类型(0=不压缩,1=LZ4,2=Zstd) + 4B crc32c
    //   （磁盘格式禁止改动，test_p1 逐字节守护）。C.5: 若 compression_≠kNone，
    //   先对 raw 块体压缩，压缩获利（compressed.size < raw.size）则写压缩
    //   字节+对应类型；不获利或库缺失回退 type=0 写原始字节，trailer[0]=0
    //   与既有格式逐字节一致。CRC 覆盖落盘字节（压缩后或原始），与 trailer
    //   语义一致。索引项的 BlockHandle.size 记录落盘块体字节数（压缩后），
    //   读端据此分配读缓冲；原始大小仅在解压时需要，由解压器自描述或按
    //   压缩格式内部长度字段推导（LZ4/Zstd 均不需要外部传入原始大小即可解压）。
    //   但为安全起见，type=0 时 size 即原始大小，解压路径直接拷贝。
    // 返回: OK 或 I/O 错误。线程安全: 仅构建线程调用。
    // 注意: 空块直接 OK（Finish 末尾调用时可能没有余量）。
    Status TableBuilder::FlushDataBlock() {
        if (data_block_.Empty()) return Status::OK();
        if (!file_) return Status::IOError("table file not open");

        Slice raw = data_block_.Finish();

        // C.5: 按配置尝试压缩块体。CompressBlock 内部判定获利与否：
        //   获利 → 返回压缩类型，body 指向压缩后字节；
        //   不获利/库缺失/kNone → 返回 kNone，body = 原始字节（逐字节回退）。
        // 关键: kNone 时直接跳过 CompressBlock——它 kNone 分支会把整块拷进
        //   output（每块 block_size 字节，切块 32000 次共 128MB 无谓拷贝），
        //   而 FlushDataBlock 在 kNone 时用的是 raw 指针而非 output。
        std::string compressed_body;
        CompressionType actual_type = compression_;
        if (compression_ != CompressionType::kNone) {
            actual_type = CompressBlock(raw, compression_, &compressed_body);
        }
        // actual_type == kNone 时 compressed_body 即原始块体副本；
        // 否则 compressed_body 为压缩后字节（size < raw.size()）。
        const char* body_ptr = (actual_type == CompressionType::kNone)
            ? raw.data() : compressed_body.data();
        size_t body_size = (actual_type == CompressionType::kNone)
            ? raw.size() : compressed_body.size();

        BlockHandle h;      // 本块句柄：offset 为文件字节偏移，size 为落盘块体字节数
        h.offset = offset_;
        h.size = body_size;

        // C.2: 后台写限速——按落盘块体+trailer 字节申请配额（空 limiter 零开销）。
        if (rate_limiter_) rate_limiter_->Request(body_size + kBlockTrailerSize);
        Status st = file_->AppendAt(Slice(body_ptr, body_size), offset_);
        if (!st.ok()) return st;
        offset_ += body_size;

        // 关键: trailer 布局固定 1B 类型 + 4B crc32c（kBlockTrailerSize=5，
        // 磁盘格式禁止改动，test_p1 逐字节守护）。
        // C.5: trailer[0] = actual_type（0=不压缩,1=LZ4,2=Zstd）。
        //   默认 kNone 时 trailer[0]=0，与既有格式逐字节一致。
        //   CRC 覆盖落盘块体字节（压缩后或原始），读端校验同一字节序列。
        char trailer[kBlockTrailerSize];
        trailer[0] = static_cast<char>(actual_type);
        uint32_t crc = CRC32C::Compute(body_ptr, body_size);
        std::memcpy(trailer + 1, &crc, 4);
        st = file_->AppendAt(Slice(trailer, kBlockTrailerSize), offset_);
        if (!st.ok()) return st;
        offset_ += kBlockTrailerSize;

        // 索引以块首 key 为分隔键：FindIndexPos 找最后一个首 key <= 目标的块。
        index_.push_back({ pending_first_key_, h });
        data_blocks_.push_back(h);
        data_block_.Reset();
        return Status::OK();
    }

    // 功能: 结束构建：落盘余量块 → 批量建 Bloom 并写 Bloom 块 → 写索引区 →
    //       写 44B footer → Sync 持久化 → 关闭文件并释放暂存缓冲。
    // 原理: 元数据（bloom/index/footer）集中在文件尾部，读端只需一次尾读
    //   即可自举；Bloom 用 HashBatch 批量哈希（可走 AVX2），比逐条哈希快。
    // 返回: OK 表示 SST 完整落盘且已 fsync；否则文件不可用（调用方负责清理）。
    // 线程安全: 仅构建线程调用；幂等——重复调用返回首次的 error_ 状态。
    // 注意: Sync 失败必须上报，不能把未持久化的 SST 登记进 MANIFEST。
    Status TableBuilder::Finish() {
        // 组合: 内容收尾 + 立即设备落盘（历史行为，字节与时序完全不变）。
        Status st = FinishUnsynced();
        if (!st.ok()) return st;
        return SyncAndClose();
    }

    // 功能: 内容收尾（数据/过滤器/索引/Footer 全部下发）但不做设备落盘。
    // 原理: 见头文件——批量 flush 把设备同步集中到提交前，摊薄同批脏页的
    //   FlushFileBuffers 成本。持久性由调用方保证：MANIFEST 登记前必须
    //   SyncAndClose 成功。
    Status TableBuilder::FinishUnsynced() {
        // 分支: 幂等保护，二次收尾不再写任何字节。
        if (finished_) return error_;
        finished_ = true;
        if (!file_) return Status::IOError("table file not open");
        if (!error_.ok()) return error_;

        // 余量块（不足 block_size 的最后一块）也要落盘。
        Status st = FlushDataBlock();
        if (!st.ok()) return st;

        // Bloom（布隆过滤器区）
        // 分支: kLearnedBloom 才需要把累积的 key 副本批量哈希（LRNB 包装
        //   输入）；standard/adaptive 已在 Add 里逐 key 哈希（bloom_.Add）。
        if (opt_.use_bloom && opt_.filter_kind == FilterKind::kLearnedBloom &&
            !bloom_key_offsets_.empty()) {
            size_t n = bloom_key_offsets_.size();
            std::vector<const char*> ptrs(n);
            std::vector<size_t> lens(n);
            // 循环: 把连续缓冲+偏移表展开成指针/长度数组，供批量哈希。
            for (size_t i = 0; i < n; ++i) {
                ptrs[i] = bloom_key_buffer_.data() + bloom_key_offsets_[i].first;
                lens[i] = bloom_key_offsets_[i].second;
            }
            // 原理: HashBatch 一次哈希全部 key（可走 AVX2 批处理），
            // 比逐条哈希快；AddRaw 直接按哈希值置位。
            std::vector<uint64_t> h64s(n);
            BloomHash::HashBatch(ptrs.data(), lens.data(), n, h64s.data());
            for (uint64_t h : h64s) bloom_.AddRaw(h);
        }

        std::string bloom_data;
        // 分支: 启用 Bloom 才产出过滤器字节；kLearnedBloom 变体再包一层
        // 学习式结构（读端按同一格式解析）。
        if (opt_.use_bloom) {
            bloom_data = bloom_.Finish();
            if (opt_.filter_kind == FilterKind::kLearnedBloom) {
                bloom_data = WrapLearnedBloom(bloom_data, bloom_key_buffer_,
                    bloom_key_offsets_);
            }
        }

        // Meta block（在 Bloom 之前写入）: range tombstone + merge operand
        // 利用 Footer 保留区 8B 存 meta_off(u32) + meta_size(u32)。
        // 旧文件保留区全零 → meta_off=0 → 无 meta block，向后兼容。
        uint32_t meta_off = 0;
        uint32_t meta_size = 0;
        if (!meta_.Empty()) {
            std::string meta_data = meta_.Finish();
            if (offset_ == 0) {
                // Footer 以 meta_off=0 表示「无 meta」。只含 Merge/DeleteRange 记录的 memtable
                // 没有数据块，因此预留一个未被引用的字节，使真实 meta 偏移非零，
                // 且不改动任何数据块编码。
                const char prefix = 0;
                st = file_->AppendAt(Slice(&prefix, 1), offset_);
                if (!st.ok()) return st;
                ++offset_;
            }
            if (offset_ > (std::numeric_limits<uint32_t>::max)() ||
                meta_data.size() > (std::numeric_limits<uint32_t>::max)())
                return Status::InvalidArgument("SST meta block exceeds format limits");

            meta_off = static_cast<uint32_t>(offset_);
            meta_size = static_cast<uint32_t>(meta_data.size());
            st = file_->AppendAt(Slice(meta_data), offset_);
            if (!st.ok()) return st;
            offset_ += meta_data.size();

            // 新格式 meta block 复用标准 5 字节
            // type/CRC trailer，紧邻 bloom_off 之前。旧格式文件
            // 通过 meta_end == bloom_off 识别。
            char trailer[kBlockTrailerSize] = {};
            trailer[0] = static_cast<char>(CompressionType::kNone);
            const uint32_t crc = CRC32C::Compute(meta_data.data(), meta_data.size());
            std::memcpy(trailer + 1, &crc, sizeof(crc));
            st = file_->AppendAt(Slice(trailer, kBlockTrailerSize), offset_);
            if (!st.ok()) return st;
            offset_ += kBlockTrailerSize;
        }

        uint64_t bloom_off = offset_;
        uint64_t bloom_size = bloom_data.size();
        // 分支: 非空才落盘；空 Bloom 时 bloom_size=0，读端跳过加载。
        if (!bloom_data.empty()) {
            st = file_->AppendAt(Slice(bloom_data), offset_);
            if (!st.ok()) return st;
            offset_ += bloom_data.size();
        }

        // Index（索引区）
        uint64_t index_off = offset_;
        // 循环: 逐项拼接索引记录：u32 klen | u64 offset | u64 size | ikey
        // （磁盘格式，禁止改动，test_p1 逐字节守护；本机小端 memcpy）。
        // 关键: 批量拼进单个 index_buf 再一次 AppendAt——原实现每项 new 一个
        // std::string + 一次 AppendAt 虚函数（32000 项 = 32000 次 malloc +
        // 32000 次虚函数调用），改为一次 reserve + 一次 append 循环 + 一次
        // 写，字节序列不变，消除收尾的逐项分配与调用开销。
        std::string index_buf;
        index_buf.reserve(index_.size() * 40);
        for (const auto& e : index_) {
            uint32_t klen = static_cast<uint32_t>(e.ikey.size());
            index_buf.append(reinterpret_cast<const char*>(&klen), 4);
            index_buf.append(reinterpret_cast<const char*>(&e.handle.offset), 8);
            index_buf.append(reinterpret_cast<const char*>(&e.handle.size), 8);
            index_buf.append(e.ikey);
        }
        if (!index_buf.empty()) {
            st = file_->AppendAt(Slice(index_buf), offset_);
            if (!st.ok()) return st;
            offset_ += index_buf.size();
        }
        uint64_t index_size = offset_ - index_off;

        // Footer（52B，磁盘格式，禁止改动，test_p1 逐字节守护）
        // kSSTMagic=0x4c534d53：文件身份魔数，读端据此识别/拒损。
        // [0..31] 区指针：index_off(8) | index_size(8) | bloom_off(8) | bloom_size(8)
        // [32..35] magic(4)
        // [36..43] meta_off(4) + meta_size(4)；meta_off=0 = 无 meta block
        // [44..47] bloom_crc32c + [48..51] index_crc32c（Q2 非数据块校验和）
        uint32_t magic = kSSTMagic;
        // Q2: 对 Bloom/Index 落盘字节算 CRC32C 写入 footer，读端打开即校验，
        //   位翻转 fail-closed（此前 index/bloom 无校验和，只能全量扫描兜底）。
        //   空区（bloom_size/index_size==0）CRC 记 0，与 meta_off==0 约定一致。
        const uint32_t bloom_crc = bloom_size == 0 ? 0
            : CRC32C::Compute(bloom_data.data(), bloom_data.size());
        const uint32_t index_crc = index_size == 0 ? 0
            : CRC32C::Compute(index_buf.data(), index_buf.size());
        char footer[kFooterSize] = {};
        std::memcpy(footer, &index_off, 8);
        std::memcpy(footer + 8, &index_size, 8);
        std::memcpy(footer + 16, &bloom_off, 8);
        std::memcpy(footer + 24, &bloom_size, 8);
        std::memcpy(footer + 32, &magic, 4);
        // meta block 指针（小端 u32）
        std::memcpy(footer + 36, &meta_off, 4);
        std::memcpy(footer + 40, &meta_size, 4);
        std::memcpy(footer + 44, &bloom_crc, 4);
        std::memcpy(footer + 48, &index_crc, 4);
        st = file_->AppendAt(Slice(footer, kFooterSize), offset_);
        if (!st.ok()) return st;
        offset_ += kFooterSize;

        // ★ 显式排空用户态写缓冲：Flush 只把字节交给底层文件（不下盘），
        // 保证文件长度完整——推迟路径在 SyncAndClose 之前就要打开 reader
        // 读 Footer，尾部字节若还留在缓冲里会读到截断文件。
        // （历史 Finish 路径靠 Sync 内部 Drain 兜底，这里提前排空后 Sync
        //   的 Drain 成为空操作，字节与时序语义不变。）
        st = file_->Flush();
        if (!st.ok()) { error_ = st; return st; }
        // 内容全部下发完成；设备落盘由 SyncAndClose 承担（Finish 立即调用，
        // 批量路径推迟到提交前集中执行）。
        return Status::OK();
    }

    // 功能: 设备落盘 + 关闭句柄 + 释放构建期缓冲。幂等。
    Status TableBuilder::SyncAndClose() {
        if (synced_) return error_;
        if (!finished_) return Status::IOError("table not finished");
        synced_ = true;
        if (!file_) return error_;   // 内容收尾已失败：返回粘性错误
        Status st = file_->Sync();
        if (!st.ok()) { error_ = st; return st; }
        file_.reset();

        bloom_key_buffer_.clear();
        bloom_key_buffer_.shrink_to_fit();
        bloom_key_offsets_.clear();
        bloom_key_offsets_.shrink_to_fit();
        return Status::OK();
    }

    // ============================================================================
    // TableReader（SST 读取器）
    // ============================================================================

    TableReader::~TableReader() = default;

    // 功能: 打开一个 SST 文件：建随机读句柄 → ParseMeta 读 footer 并加载
    //       bloom/index 常驻内存 → 返回可用的读取器。
    // 原理: 元数据集中在文件尾部（footer 44B 自举），打开只需尾读一次
    //   加两次元数据区读；数据块按需经 ReadBlock 走 cache/磁盘。
    // 参数: path SST 路径；cache 全库共享分片 LRU block cache（可为空，
    //   为空则每次读盘）。返回: 读取器；打开失败/格式损坏返回 nullptr。
    // 线程安全: 打开期单线程；返回后所有读接口 const 可并发。
    std::shared_ptr<TableReader> TableReader::Open(
        const std::string& path, std::shared_ptr<ShardedLRUCache> cache,
        bool use_mmap, bool use_direct_io) {
        uint64_t file_number = ParseFileNumberFromPath(path);

        auto r = std::shared_ptr<TableReader>(
            new TableReader(path, file_number, std::move(cache)));

        Status st = FileSystem::Default()->NewRandomAccessFile(path, &r->file_);
        if (!st.ok()) return nullptr;

        r->file_size_ = r->file_->Size();

        // mmap 优化: 如果 use_mmap=true，用 MmapRandomAccessFile 包装替换原始文件。
        // mmap 失败时回退到原始文件（pread/ReadFile），不报错。
        if (use_mmap && r->file_size_ > 0) {
            auto mmap_file = std::make_unique<MmapRandomAccessFile>(
                path, r->file_size_);
            if (mmap_file->Valid()) {
                r->file_ = std::move(mmap_file);
            }
            // mmap 失败: 保持原始 file_ 不变，静默回退
        }
        // Direct I/O：use_mmap=false 时启用（mmap 优先），绕过 OS page cache。
        // 打开/对齐失败回退到原始文件。
        else if (use_direct_io && r->file_size_ > 0) {
            auto dio_file = std::make_unique<DirectIORandomAccessFile>(
                path, r->file_size_);
            if (dio_file->Valid()) {
                r->file_ = std::move(dio_file);
            }
        }

        if (!r->ParseMeta()) return nullptr;
        r->EnsureMetaLoaded();
        if (!r->meta_status_.ok()) return nullptr;
        return r;
    }

    // 功能: 解析尾部 kFooterSize 字节 footer，校验 magic 与区间合法性，加载 bloom 与
    //       index 区到内存（数据块不读）。
    // 原理: footer 布局固定（磁盘格式，禁止改动，test_p1 逐字节守护）：
    //   4 个 u64（index/bloom 的 off/size）+ u32 magic + u32 meta_off + u32 meta_size
    //   + u32 bloom_crc32c + u32 index_crc32c（Q2 非数据块校验和）。
    //   所有偏移用 InRange 防回绕校验，损坏即拒绝。
    // 返回: true 元数据完整；false=截断/magic 不符/越界/索引未精确消费完
    //   （文件不可用）。索引区按记录精确铺满，klen 越界或尾部零头都是损坏，
    //   不能截断后当正常索引打开。
    // 线程安全: 仅打开期调用一次。
    bool TableReader::ParseMeta() {
        // 分支: 文件比 footer 还小或句柄缺失 → 必为损坏。
        if (file_size_ < kFooterSize) return false;
        if (!file_) return false;

        // 尾读 kFooterSize 字节 footer（磁盘格式，禁止改动，test_p1 逐字节守护）。
        char footer[kFooterSize];
        Slice result;
        Status st = file_->Read(file_size_ - kFooterSize, kFooterSize, &result, footer);
        if (!st.ok() || result.size() != kFooterSize) return false;

        uint64_t index_off, index_size, bloom_off, bloom_size;
        uint32_t magic;
        std::memcpy(&index_off, footer, 8);
        std::memcpy(&index_size, footer + 8, 8);
        std::memcpy(&bloom_off, footer + 16, 8);
        std::memcpy(&bloom_size, footer + 24, 8);
        std::memcpy(&magic, footer + 32, 4);
        // 关键: magic=kSSTMagic（0x4c534d53，磁盘格式禁改）识别文件身份，
        // 不符即非本引擎 SST 或已损坏。
        if (magic != kSSTMagic) return false;

        // Meta block 指针（Footer 保留区 [36..43]）
        // 旧文件保留区全零 → meta_off=0 = 无 meta block（向后兼容）
        std::memcpy(&meta_off_, footer + 36, 4);
        std::memcpy(&meta_size_, footer + 40, 4);
        // Q2 非数据块 CRC（[44..51]）：Bloom/Index 区校验和，读入后比对。
        std::memcpy(&bloom_crc_, footer + 44, 4);
        std::memcpy(&index_crc_, footer + 48, 4);
        // meta 区间校验（与 index/bloom 同一口径）: meta_off=0 表示无 meta block
        //（保留区全零，此时 meta_size 必须同为 0）；否则区间必须完整落在文件内，
        // 防损坏 footer 的 meta 指针导致越界读或按 meta_size 分配巨量内存（OOM）。
        if ((meta_off_ == 0) != (meta_size_ == 0)) return false;
        meta_crc_present_ = false;
        if (meta_off_ != 0) {
            if (!InRange(meta_off_, meta_size_, file_size_)) return false;
            const uint64_t meta_end = static_cast<uint64_t>(meta_off_) + meta_size_;
            if (meta_end == bloom_off) {
                meta_crc_present_ = false; // 旧格式文件
            }
            else if (meta_end + kBlockTrailerSize == bloom_off) {
                meta_crc_present_ = true;
            }
            else {
                return false;
            }
            const uint64_t stored_size = static_cast<uint64_t>(meta_size_) +
                (meta_crc_present_ ? kBlockTrailerSize : 0);
            if (!InRange(meta_off_, stored_size, file_size_)) return false;
        }

        // Footer 是文件最后 kFooterSize 字节；Bloom 与 Index 必须按写入布局无缝
        // 相接，Index 必须紧贴 Footer。只检查各自 InRange 不够：一个合法
        // 的短 Index 前面/后面可能留出无主字节，导致恢复静默少读索引项。
        const uint64_t footer_offset = file_size_ - kFooterSize;
        if (index_off > footer_offset ||
            index_size > footer_offset - index_off ||
            bloom_off > index_off ||
            bloom_size != index_off - bloom_off)
            return false;
        // 旧格式 Meta block 没有 5 字节 CRC trailer。保留既有兼容布局：
        // 可能把被移除 trailer 长度的字节作为 padding 留在 Footer 之前；
        // 其余布局要求 Index 恰好终止于 Footer。
        const uint64_t index_padding = footer_offset - index_off - index_size;
        if (index_padding != 0 &&
            (meta_off_ == 0 || meta_crc_present_ ||
                index_padding > kBlockTrailerSize))
            return false;

        // 分支: 元数据区间必须完整落在文件内（防损坏偏移导致越界读）。
        if (!InRange(index_off, index_size, file_size_)) return false;
        if (!InRange(bloom_off, bloom_size, file_size_)) return false;

        index_off_ = index_off;
        index_size_ = index_size;
        bloom_off_ = bloom_off;
        bloom_size_ = bloom_size;
        // data_end_: 数据区上界 = bloom 区起点（数据块必须在其之前）。
        // 数据块的结束位置早于元数据起点，而不仅仅是早于 Bloom。
        data_end_ = meta_off_ != 0 ? meta_off_ : bloom_off;
        if (data_end_ > file_size_) data_end_ = file_size_;

        // 分支: 有 bloom 区则整块读入常驻内存（点查每 key 都要探测，
        // 不能走按需读盘）；空区表示写端未启用 Bloom。
        if (bloom_size > 0) {
            std::string bloom_data(bloom_size, '\0');
            st = file_->Read(bloom_off, bloom_size, &result, bloom_data.data());
            if (!st.ok() || result.size() != bloom_size) return false;
            // Q2: 校验 bloom 区 CRC（footer 中的 bloom_crc32c），位翻转 fail-closed。
            if (bloom_crc_ != 0 &&
                CRC32C::Compute(bloom_data.data(), bloom_data.size()) != bloom_crc_)
                return false;
            bloom_ = BloomFilter(std::move(bloom_data));
        }

        // 分支: 有 index 区则读入并逐项解析成内存索引数组。
        if (index_size > 0) {
            std::string index_data(index_size, '\0');
            st = file_->Read(index_off, index_size, &result, index_data.data());
            if (!st.ok() || result.size() != index_size) return false;
            // Q2: 校验 index 区 CRC（footer 中的 index_crc32c），位翻转 fail-closed。
            if (index_crc_ != 0 &&
                CRC32C::Compute(index_data.data(), index_data.size()) != index_crc_)
                return false;

            const char* p = index_data.data();
            const char* lim = p + index_size;
            // 循环: 逐项消费索引记录（每项 20B 定长头 + klen 字节 ikey，
            // 磁盘格式禁改）。写端按记录精确铺满 index_size，没有填充。
            while (p + 20 <= lim) {
                uint32_t klen;
                BlockHandle h;
                std::memcpy(&klen, p, 4);
                std::memcpy(&h.offset, p + 4, 8);
                std::memcpy(&h.size, p + 12, 8);
                p += 20;

                // 分支: klen 超出剩余，或记录结束后仍有不足一条头的零头
                // → 索引被截断/改写。不能当成正常结束：丢掉后半段索引会让
                // 这些键在本文件里“不存在”，上层读到更旧层的值。
                if (static_cast<uint64_t>(klen) > static_cast<uint64_t>(lim - p))
                    return false;
                // 分支: 块体+trailer 加法防溢出 + 必须落在数据区内，
                // 否则判损坏（拒绝任何越界块句柄）。
                if (h.size > (std::numeric_limits<uint64_t>::max)() - kBlockTrailerSize ||
                    !InRange(h.offset, h.size + kBlockTrailerSize, data_end_))
                    return false;
                index_.push_back({ std::string(p, klen), h });
                p += klen;
            }
            if (p != lim) return false;
        }

        num_entries_ = index_.size();
        return ValidateIndexLayout();
    }

    // 功能: 按块句柄取一个数据块（点查与跨块补查共用）：先查分片 LRU
    //       cache，命中直接返回；未命中读盘、校验 trailer 后插入缓存。
    // 原理: cache 命中路径零磁盘 I/O，是点查延迟核心；分片 LRU 按
    //   (file_number, offset) 哈希分片，降低多线程读同一 cache 的锁争用。
    //   未命中一次读「块体+5B trailer」，CRC 校验通过才进缓存，坏块
    //   绝不污染 cache。
    // 参数: h 块句柄（offset/size，size 不含 trailer）；block 出参句柄。
    // 返回: OK / IOError / Corruption（越界、截断、压缩类型、CRC 不符）。
    // 线程安全: const 可并发；底层 RandomAccessFile 需支持并发 pread，
    //   cache 自带分片锁。
    Status TableReader::ReadBlock(const BlockHandle& h,
        std::shared_ptr<Block>* block, bool bypass_cache) const {
        block->reset();
        if (!file_) return Status::IOError("SST file is not open: " + path_);
        // 分支: 句柄防溢出 + 越界校验（损坏元数据在此拦截）。
        if (h.size > SIZE_MAX - kBlockTrailerSize ||
            !InRange(h.offset, h.size + kBlockTrailerSize, file_size_))
            return Status::Corruption("data block is out of range: " + path_);

        // 快路径: 查 cache——键 = (文件号, 块偏移)，命中即返回，免磁盘 I/O。
        ShardedLRUCache::CacheKey ck{ file_number_, h.offset };
        if (cache_ && !bypass_cache) {
            EngineCounters::block_cache_lookups.fetch_add(1, std::memory_order_relaxed);
            *block = cache_->Lookup(ck);
            if (*block) {
                EngineCounters::block_cache_hits.fetch_add(1, std::memory_order_relaxed);
                return Status::OK();
            }
            EngineCounters::block_cache_misses.fetch_add(1, std::memory_order_relaxed);
        }

        // 慢路径: cache 未命中 → 一次读落盘块体+trailer（kBlockTrailerSize=5，
        // 磁盘格式禁改，test_p1 逐字节守护）。
        // C.5: h.size 为落盘块体字节数（压缩后），读 h.size+5 字节。
        std::string data(h.size + kBlockTrailerSize, '\0');
        Slice result;
        Status st = file_->Read(h.offset, data.size(), &result, data.data());
        if (!st.ok()) return st;
        // 分支: 短读 = 文件截断，判损坏。
        if (result.size() != data.size())
            return Status::Corruption("truncated data block: " + path_);

        // C.5: trailer 首字节为压缩类型（0=不压缩,1=LZ4,2=Zstd）。
        //   读取类型后按类型分派：kNone 直接用落盘字节；kLZ4/kZstd 解压。
        CompressionType ctype = static_cast<CompressionType>(
            static_cast<uint8_t>(data[h.size]));

        // 关键: crc32c 校验落盘块体（trailer 后 4 字节为存盘校验和），
        // 覆盖压缩后字节（与写端一致），不符即损坏，绝不把坏块放进 cache。
        uint32_t stored_crc;
        std::memcpy(&stored_crc, data.data() + h.size + 1, 4);
        uint32_t actual_crc = CRC32C::Compute(data.data(), h.size);
        if (stored_crc != actual_crc)
            return Status::Corruption("data block checksum mismatch: " + path_);

        EngineCounters::block_reads.fetch_add(1, std::memory_order_relaxed);
        EngineCounters::block_read_bytes.fetch_add(data.size(), std::memory_order_relaxed);

        // C.5: 解压——kNone 时直接用落盘字节（h.size 即原始大小，行为与
        //   既有完全一致）；kLZ4/kZstd 调 DecompressBlock 解压到 block_body。
        //   解压失败（库缺失/格式损坏）返回 Corruption。
        std::string block_body;
        if (ctype == CompressionType::kNone) {
            // 不压缩: 直接取落盘块体（行为与既有完全一致）。
            block_body.assign(data.data(), h.size);
        } else {
            // 压缩块: 解压。expected_size 无法从 handle 获知（h.size 是压缩后
            //   大小），LZ4/Zstd 解压器从压缩流内部推导原始大小。
            //   内置 LZ4 解压器需要 expected_size，但标准 LZ4 block 格式不
            //   自带原始大小——此处用渐进策略：先按压缩比的保守上界分配，
            //   解压器返回实际大小。
            Status dec_st = DecompressBlock(
                Slice(data.data(), h.size), ctype, 0, &block_body);
            if (!dec_st.ok()) return dec_st;
        }

        data = std::move(block_body);  // 块体（解压后或原始），用于缓存/构造
        if (cache_ && !bypass_cache) {
            // 5.4：ReadBlock 立即要读该块，eager=true 同锁构造并返回句柄，
            // 省去二次哈希 + 二次加锁的 Lookup。预取路径则用默认惰性模式。
            *block = cache_->Insert(ck, data, /*eager=*/true);
        }
        // 分支: 无 cache 或 Insert 未返回句柄 → 本地构造 Block 兜底。
        if (!*block) *block = std::make_shared<Block>(std::move(data));
        return Status::OK();
    }

    // 功能: 在内存索引里二分定位可能包含 user_key 的数据块下标。
    // 原理: 索引项以块首 key 为分隔键（升序），lower_bound 找第一个
    //   首 key >= 目标的块，其前一块即唯一候选（块内 key < 下一块首 key）；
    //   目标小于全部首 key 时回退第 0 块。O(log n) 次 Slice 比较，无拷贝。
    // 返回: 候选块下标（空索引返回 0，调用方需自查 index_ 是否为空）。
    // 线程安全: const 只读，可并发。
    size_t TableReader::FindIndexPos(const Slice& user_key) const {
        if (index_.empty()) return 0;

        // 循环: 标准 lower_bound 二分；终止 lo==hi，每轮折半缩小范围。
        size_t lo = 0, hi = index_.size();
        while (lo < hi) {
            size_t mid = lo + (hi - lo) / 2;
            Slice mid_user = UserKeyOf(Slice(index_[mid].ikey));
            if (mid_user.compare(user_key) < 0) lo = mid + 1;
            else hi = mid;
        }
        return lo == 0 ? 0 : lo - 1;
    }

    // 功能: SST 内点查一个 user key 在 snapshot_seq 快照下可见的最新版本：
    //       Bloom 拦截 → 索引二分定位块 → 块内 Seek 找 seq <= snapshot_seq
    //       的第一条记录（B.3）。
    // 原理: Bloom filter 先挡掉绝大多数不存在的 key，避免无效磁盘读
    //   （读放大控制核心）；命中候选块后按 (user_key, snapshot_seq, kValue)
    //   构造探测键 Seek——internal key 序为 user_key 升序、seq 降序，故
    //   Seek 落点即该 user key 中 seq <= snapshot_seq 的最新记录。
    //   snapshot_seq 默认 kMaxSequenceNumber（无快照）：探测键与原版
    //   「seq 取 56 位上限、type=0」完全一致（type 字节不影响落点——同一
    //   seq 至多一条记录），行为不变（B.3 守护）。
    // 参数: user_key 目标用户键；snapshot_seq 读快照序列号。
    // 返回: Result{found,value,type,status}；found=false 表示本文件无此
    //   key 的可见版本（含 Bloom 误报情形）。
    // 线程安全: const 可并发（cache/文件句柄支持并发读）。
    // 注意: 返回的是本文件内快照可见的最新版本；跨文件新旧裁决由上层
    //   （DB::Get 按 L0 新→旧 / 层序）完成。多版本保留（B.3 compaction）
    //   使同一 user key 的记录可能跨块切分，候选块未命中时逐块补查后续块。
    // 功能: 记录一次 Bloom 拒绝到遥测计数器（lookups + bloom_rejects）。
    // 用途: L0 预过滤路径中 Bloom 拒绝的文件不进入 Get()，通过此方法
    //   递增计数器保持统计口径一致。
    void TableReader::RecordBloomReject() const {
        if (telemetry_) {
            telemetry_->lookups.fetch_add(1, std::memory_order_relaxed);
            telemetry_->bloom_rejects.fetch_add(1, std::memory_order_relaxed);
        }
    }

    TableReader::Result TableReader::Get(const Slice& user_key,
        uint64_t snapshot_seq) const {
        Result res;
        if (telemetry_) telemetry_->lookups.fetch_add(1, std::memory_order_relaxed);
        // 分支: Bloom 明确否定 → 直接返回不存在，零磁盘 I/O（快路径）。
        if (!bloom_.Empty() && !bloom_.MightContain(user_key)) {
            if (telemetry_) telemetry_->bloom_rejects.fetch_add(1, std::memory_order_relaxed);
            return res;
        }
        const bool bloom_said_yes = !bloom_.Empty();
        if (bloom_said_yes && telemetry_)
            telemetry_->bloom_hits.fetch_add(1, std::memory_order_relaxed);

        size_t idx = FindIndexPos(user_key);
        // 分支: 索引为空（idx 越界）→ 无数据块可查；Bloom 说有可能却
        // 无索引，计一次误报。
        if (idx >= index_.size()) {
            if (bloom_said_yes && telemetry_)
                telemetry_->false_positives.fetch_add(1, std::memory_order_relaxed);
            return res;
        }

        std::shared_ptr<Block> block;
        res.status = ReadBlock(index_[idx].handle, &block);
        if (!res.status.ok()) return res;

        // 探测键 = user_key + 8B tag（seq=snapshot_seq、type=kValue）：
        // 在 user_key 升序 / seq 降序的块内序里排在该 user key 全部
        // seq <= snapshot_seq 记录之前，Seek 落点即快照可见的最新版本。
        // 无快照（kMaxSequenceNumber）时与原「seq 取 56 位上限」探测一致。
        // 常见 key 的探测键直接放在栈缓冲；超长 user key 才走 string fallback。
        constexpr size_t kInlineProbeBytes = 256;
        std::array<char, kInlineProbeBytes> probe_inline;
        std::string probe_overflow;
        const size_t probe_size = user_key.size() + 8;
        char* probe_data = nullptr;
        const uint64_t probe_tag =
            (snapshot_seq << 8) | static_cast<uint8_t>(ValueType::kValue);
        if (probe_size <= probe_inline.size()) {
            probe_data = probe_inline.data();
            if (!user_key.empty())
                std::memcpy(probe_data, user_key.data(), user_key.size());
            EncodeFixed64BE(probe_data + user_key.size(), probe_tag);
        } else {
            // 长 key 回退路径保留旧的 reserve+append 行为，
            // 而不是用 resize() 把整个溢出缓冲清零。
            probe_overflow.reserve(probe_size);
            if (!user_key.empty())
                probe_overflow.append(user_key.data(), user_key.size());
            char seq_buf[8];
            EncodeFixed64BE(seq_buf, probe_tag);
            probe_overflow.append(seq_buf, sizeof(seq_buf));
            probe_data = probe_overflow.data();
        }
        const Slice probe(probe_data, probe_size);

        // found_key 指向 seek_scratch 的 caller-owned 缓冲，整个 Get 调用期间有效。
        Block::SeekScratch seek_scratch;
        Slice found_key;
        Slice found_value;
        bool seek_ok = block->Seek(probe, &seek_scratch, &found_key, &found_value);

        // 分支: 候选块内 Seek 落空或落点 user key 不符 → 目标键的可见记录
        // 可能落在后续块（索引以块首 key 分隔存在边界情形；B.3 多版本保留
        // 后同一 user key 的记录可能跨块切分）→ 逐块补查后续块，直到命中
        // 或越过该 user key 的区间（块首 user key 更大即终止）。
        // 无快照时每个 user key 至多一条记录，首块即命中，循环至多一轮。
        while (!seek_ok || UserKeyOf(found_key).compare(user_key) != 0) {
            if (idx + 1 >= index_.size()) break;   // 无后续块可查
            ++idx;
            // 分支: 下一块首键的 user key 已大于目标 → 目标记录不可能在
            // 更后的块里（块按 internal key 升序），终止补查。
            if (UserKeyOf(Slice(index_[idx].ikey)).compare(user_key) > 0) break;
            std::shared_ptr<Block> next;
            res.status = ReadBlock(index_[idx].handle, &next);
            if (!res.status.ok()) return res;
            seek_ok = next->Seek(probe, &seek_scratch, &found_key, &found_value);
            if (seek_ok) block = std::move(next);
        }
        // 分支: 全部候选块落空 → key 无可见版本（Bloom 误报计数）。
        if (!seek_ok) {
            if (bloom_said_yes && telemetry_)
                telemetry_->false_positives.fetch_add(1, std::memory_order_relaxed);
            return res;
        }

        // 分支: Seek 落点的 user key 不等于目标 → 命中的是相邻更大的
        // key，本文件无目标 key 的可见版本（Bloom 误报计数）。
        if (UserKeyOf(found_key).compare(user_key) != 0) {
            if (bloom_said_yes && telemetry_)
                telemetry_->false_positives.fetch_add(1, std::memory_order_relaxed);
            return res;
        }

        // 命中: 取值并从 internal key 尾部 tag 解出类型（值/删除标记）与序列号。
        res.found = true;
        res.value.assign(found_value.data(), found_value.size());
        uint64_t tag = DecodeFixed64BE(found_key.data() + found_key.size() - 8);
        res.type = static_cast<ValueType>(tag & 0xFF);
        res.seq = tag >> 8;
        if (telemetry_) telemetry_->found.fetch_add(1, std::memory_order_relaxed);
        return res;
    }

    // 功能: 把本文件尚未缓存的数据块经异步 I/O 后端批量预取进 block
    //       cache（顺序扫描/compaction 前调用），随机读转批量顺序读。
    // 原理: 每批最多 kWindow=32 个块一次 Submit+Wait，摊薄系统调用与
    //   等待开销；缓存里只放原始字节（Insert 默认 eager=false 惰性模式，
    //   5.4）——预取的块可能用不上，避免白白构造 Block 浪费 CPU；真正
    //   读到时 ReadBlock 的 Lookup 再构造。
    // 参数: backend 异步 I/O 后端（null 时直接 OK，调用方降级同步读）。
    // 返回: OK（含无块可取）/ 后端 Submit/Wait 错误。单块读失败或校验
    //   不过仅跳过该块，不报错——后续 ReadBlock 会同步重读并如实报错。
    // 线程安全: const 可并发；cache 自带分片锁，后端需支持并发提交。
    Status TableReader::PrefetchDataBlocks(AsyncIOBackend* backend) const {
        if (!backend || !file_ || index_.empty()) return Status::OK();

        const bool private_prefetch =
            private_prefetch_.load(std::memory_order_acquire);
        if (!private_prefetch && !cache_) return Status::OK();

        struct Pending {
            BlockHandle handle;
            std::string buf;
            size_t reserved_bytes = 0;
        };
        constexpr size_t kWindow = 32;
        constexpr size_t kDefaultPrefetchBudgetBytes = 16ull * 1024 * 1024;
        const size_t budget_bytes = private_prefetch
            ? private_prefetch_limit_bytes_.load(std::memory_order_relaxed)
            : kDefaultPrefetchBudgetBytes;

        const auto reserve_private = [this](size_t bytes) noexcept {
            size_t current =
                private_prefetch_buffered_bytes_.load(std::memory_order_relaxed);
            const size_t limit =
                private_prefetch_limit_bytes_.load(std::memory_order_relaxed);
            for (;;) {
                if (current > limit || bytes > limit - current) return false;
                if (private_prefetch_buffered_bytes_.compare_exchange_weak(
                    current, current + bytes,
                    std::memory_order_relaxed, std::memory_order_relaxed))
                    return true;
            }
        };
        const auto release_item = [this](Pending& item) noexcept {
            if (item.reserved_bytes != 0) {
                private_prefetch_buffered_bytes_.fetch_sub(
                    item.reserved_bytes, std::memory_order_relaxed);
                item.reserved_bytes = 0;
            }
        };
        const auto release_all = [&release_item](std::vector<Pending>& items) noexcept {
            for (auto& item : items) release_item(item);
        };
        const auto store_private = [this, &release_item](Pending& item) noexcept {
            try {
                std::lock_guard<std::mutex> lk(prefetch_mu_);
                const bool inserted = prefetch_buf_.try_emplace(
                    item.handle.offset, std::move(item.buf)).second;
                if (inserted) {
                    item.reserved_bytes = 0;
                    return true;
                }
            } catch (...) {
                // 内存不足时放弃预取，后续 Iterator 走同步读取。
            }
            release_item(item);
            return false;
        };
        const auto validate_block = [](const Pending& item,
            CompressionType* type) noexcept {
            if (item.buf.size() != item.handle.size + kBlockTrailerSize) return false;
            *type = static_cast<CompressionType>(
                static_cast<uint8_t>(item.buf[item.handle.size]));
            uint32_t stored_crc = 0;
            std::memcpy(&stored_crc,
                item.buf.data() + item.handle.size + 1, sizeof(stored_crc));
            return stored_crc == CRC32C::Compute(item.buf.data(), item.handle.size);
        };
        const auto record_prefetch = [](size_t bytes) noexcept {
            EngineCounters::prefetch_blocks.fetch_add(1, std::memory_order_relaxed);
            EngineCounters::prefetch_bytes.fetch_add(bytes, std::memory_order_relaxed);
        };

        size_t cursor = 0;
        while (cursor < index_.size()) {
            std::vector<Pending> pending;
            size_t pending_bytes = 0;
            try {
                pending.reserve(kWindow);
            } catch (...) {
                return Status(Code::kIOError);
            }

            // 每轮只物化最多 32 块；字节预算约束这一批与尚未消费的私有缓冲。
            while (cursor < index_.size() && pending.size() < kWindow) {
                const auto& entry = index_[cursor++];
                // 私有模式的 Iterator 不读取共享 cache，不能因 cache 命中而跳过。
                if (!private_prefetch && cache_) {
                    ShardedLRUCache::CacheKey ck{ file_number_, entry.handle.offset };
                    EngineCounters::block_cache_lookups.fetch_add(
                        1, std::memory_order_relaxed);
                    if (cache_->Lookup(ck)) {
                        EngineCounters::block_cache_hits.fetch_add(
                            1, std::memory_order_relaxed);
                        continue;
                    }
                    EngineCounters::block_cache_misses.fetch_add(
                        1, std::memory_order_relaxed);
                }

                if (entry.handle.size > SIZE_MAX - kBlockTrailerSize ||
                    !InRange(entry.handle.offset,
                        entry.handle.size + kBlockTrailerSize, file_size_))
                    continue;
                const size_t bytes = entry.handle.size + kBlockTrailerSize;
                if (pending_bytes > budget_bytes ||
                    bytes > budget_bytes - pending_bytes)
                    continue;

                Pending item;
                item.handle = entry.handle;
                if (private_prefetch) {
                    if (!reserve_private(bytes)) continue;
                    item.reserved_bytes = bytes;
                }
                try {
                    item.buf.resize(bytes);
                    pending.push_back(std::move(item));
                    pending_bytes += bytes;
                } catch (...) {
                    release_item(item);
                    release_all(pending);
                    return Status(Code::kIOError);
                }
            }
            if (pending.empty()) continue;

            if (file_->NativeHandle() == nullptr) {
                // mmap/无原生句柄：同步读取一个有界窗口；私有模式保存完整 trailer。
                for (auto& item : pending) {
                    Slice result;
                    Status read_status;
                    try {
                        read_status = file_->Read(item.handle.offset, item.buf.size(),
                            &result, item.buf.data());
                    } catch (...) {
                        release_item(item);
                        continue;
                    }
                    if (!read_status.ok() || result.size() != item.buf.size()) {
                        release_item(item);
                        continue;
                    }
                    CompressionType type = CompressionType::kNone;
                    if (!validate_block(item, &type)) {
                        release_item(item);
                        continue;
                    }
                    if (private_prefetch) {
                        if (store_private(item))
                            record_prefetch(item.handle.size + kBlockTrailerSize);
                        continue;
                    }

                    std::string block_body;
                    try {
                        if (type == CompressionType::kNone) {
                            block_body.assign(item.buf.data(), item.handle.size);
                        } else {
                            Status dec = DecompressBlock(
                                Slice(item.buf.data(), item.handle.size), type, 0,
                                &block_body);
                            if (!dec.ok()) continue;
                        }
                        ShardedLRUCache::CacheKey ck{
                            file_number_, item.handle.offset };
                        cache_->Insert(ck, std::move(block_body), false);
                    } catch (...) {
                        release_all(pending);
                        return Status(Code::kIOError);
                    }
                    record_prefetch(item.handle.size + kBlockTrailerSize);
                }
                continue;
            }

            std::vector<AsyncIOBackend::Request> requests;
            try {
                requests.reserve(pending.size());
                for (size_t i = 0; i < pending.size(); ++i) {
                    AsyncIOBackend::Request request;
                    request.file = file_.get();
                    request.offset = pending[i].handle.offset;
                    request.buf = pending[i].buf.data();
                    request.len = pending[i].buf.size();
                    request.user_data = i;
                    requests.push_back(request);
                }
            } catch (...) {
                release_all(pending);
                return Status(Code::kIOError);
            }

            Status st = backend->Submit(requests);
            if (!st.ok()) {
                release_all(pending);
                return st;
            }
            std::vector<uint64_t> completed;
            std::vector<Status> statuses;
            st = backend->Wait(static_cast<unsigned>(pending.size()),
                &completed, &statuses);
            if (!st.ok()) {
                release_all(pending);
                return st;
            }
            if (completed.size() != pending.size() ||
                statuses.size() != pending.size()) {
                release_all(pending);
                return Status(Code::kIOError);
            }

            std::vector<int> order;
            try {
                order.assign(pending.size(), -1);
            } catch (...) {
                release_all(pending);
                return Status(Code::kIOError);
            }
            for (size_t k = 0; k < completed.size(); ++k) {
                if (completed[k] >= pending.size() ||
                    order[completed[k]] != -1) {
                    release_all(pending);
                    return Status(Code::kIOError);
                }
                order[completed[k]] = static_cast<int>(k);
            }

            for (size_t i = 0; i < pending.size(); ++i) {
                auto& item = pending[i];
                if (order[i] < 0 || !statuses[static_cast<size_t>(order[i])].ok()) {
                    release_item(item);
                    continue;
                }
                CompressionType type = CompressionType::kNone;
                if (!validate_block(item, &type)) {
                    release_item(item);
                    continue;
                }
                if (private_prefetch) {
                    if (store_private(item))
                        record_prefetch(item.handle.size + kBlockTrailerSize);
                    continue;
                }

                std::string block_body;
                try {
                    if (type == CompressionType::kNone) {
                        block_body.assign(item.buf.data(), item.handle.size);
                    } else {
                        Status dec = DecompressBlock(
                            Slice(item.buf.data(), item.handle.size), type, 0,
                            &block_body);
                        if (!dec.ok()) continue;
                    }
                    ShardedLRUCache::CacheKey ck{
                        file_number_, item.handle.offset };
                    cache_->Insert(ck, std::move(block_body), false);
                } catch (...) {
                    release_all(pending);
                    return Status(Code::kIOError);
                }
                record_prefetch(item.handle.size + kBlockTrailerSize);
            }
        }
        return Status::OK();
    }

    // ============================================================================
    // TableReader::Iterator（SST 迭代器）
    // ============================================================================

    // 功能: 构造顺序扫描迭代器并定位到全文件第一条记录。
    // 注意: 本迭代器只提供顺序遍历（无 Seek 方法）；点查的块内定位由
    //   Get 里的 Block::Seek 完成。compaction 归并即靠本迭代器逐条取序。
    // 线程安全: 每个迭代器仅由一个线程使用；底层 reader 可共享。
    TableReader::Iterator::Iterator(const TableReader* r) : r_(r) {
        // 分支: 文件句柄缺失 → 记录错误态，迭代器立即无效。
        if (!r_->file_) {
            status_ = Status::IOError("SST file is not open: " + r_->path_);
            return;
        }
        valid_ = AdvanceEntry();
    }

    TableReader::Iterator::~Iterator() = default;

    // 功能: 顺序加载下一个数据块到迭代器私有缓冲：读盘 → trailer/CRC
    //       校验 → 解析 restart 数组定位记录区边界 → 游标复位到块首。
    // 原理: 迭代器不走 block cache（compaction 每块只读一次，缓存反而
    //   挤占点查热块）；私有 buf_ 复用避免每块堆分配。restart 数组在
    //   块尾（4B 个数 + 每项 4B 偏移），据此算出记录区上界。
    // 返回: true 加载成功；false 全部块读完或损坏（status_ 记错误）。
    // 线程安全: 仅本迭代器所属线程调用。
    bool TableReader::Iterator::LoadBlock() {
        // 分支: 块下标越过索引末尾 → 正常扫描结束（非错误）。
        if (block_idx_ >= r_->index_.size()) return false;

        // 分支: 句柄防溢出/越界/块体连 4B restart 计数都放不下 → 损坏。
        const auto& h = r_->index_[block_idx_].handle;
        if (h.size > SIZE_MAX - kBlockTrailerSize ||
            !InRange(h.offset, h.size + kBlockTrailerSize, r_->file_size_)) {
            status_ = Status::Corruption("data block is out of range: " + r_->path_);
            return false;
        }
        if (h.size < 4) {
            status_ = Status::Corruption("data block is too small: " + r_->path_);
            return false;
        }

        // C4: 私有预取缓冲命中 → 直接取走已校验块体（预取时已验 trailer/CRC），
        // 免一次磁盘读；消费即移除，缓冲随扫描推进收敛到空。
        // C.5: 预取缓冲只缓存落盘块体（不含 trailer），压缩类型信息丢失。
        //   预取命中后需额外读 1 字节 trailer 判断是否压缩——压缩块则回退
        //   ReadBlock（走 cache 解压路径），不消费预取缓冲。
        bool from_prefetch = false;
        if (r_->private_prefetch_.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lk(r_->prefetch_mu_);
            auto it = r_->prefetch_buf_.find(h.offset);
            if (it != r_->prefetch_buf_.end()) {
                const size_t stored_bytes = it->second.size();
                if (stored_bytes == h.size + kBlockTrailerSize) {
                    buf_ = std::move(it->second);
                    r_->prefetch_buf_.erase(it);
                    r_->private_prefetch_buffered_bytes_.fetch_sub(
                        stored_bytes, std::memory_order_relaxed);
                    from_prefetch = true;
                } else {
                    r_->prefetch_buf_.erase(it);
                    r_->private_prefetch_buffered_bytes_.fetch_sub(
                        stored_bytes, std::memory_order_relaxed);
                }
            }
        }

        // C.5: 获取压缩类型。预取命中时单独读 1 字节 trailer 首字节；
        //   同步读取时从 buf_ 的 trailer 区直接取（CRC 校验同此一次完成）。
        //   type=0（不压缩）走原有路径直接解析 restart 数组；
        //   type≠0 压缩块解压后再解析。
        CompressionType ctype = CompressionType::kNone;
        if (from_prefetch) {
            // 私有预取保留完整 payload+trailer；Iterator 直接在内存中取得类型和 CRC。
            if (buf_.size() != h.size + kBlockTrailerSize) {
                status_ = Status::Corruption("invalid private prefetch block size: " + r_->path_);
                return false;
            }
            ctype = static_cast<CompressionType>(
                static_cast<uint8_t>(buf_[h.size]));
            uint32_t stored_crc = 0;
            std::memcpy(&stored_crc, buf_.data() + h.size + 1, sizeof(stored_crc));
            if (stored_crc != CRC32C::Compute(buf_.data(), h.size)) {
                status_ = Status::Corruption("private prefetch checksum mismatch: " + r_->path_);
                return false;
            }
            if (ctype == CompressionType::kNone) {
                buf_.resize(h.size);
            } else {
                std::string decompressed;
                Status ds = DecompressBlock(
                    Slice(buf_.data(), h.size), ctype, 0, &decompressed);
                if (!ds.ok()) { status_ = ds; return false; }
                buf_ = std::move(decompressed);
            }
        } else {
            // 同步读取: 一次读块体+trailer 并逐项校验（与 ReadBlock 同格式约束）。
            buf_.resize(h.size + kBlockTrailerSize);
            Slice result;
            Status st = r_->file_->Read(h.offset, buf_.size(), &result, buf_.data());
            EngineCounters::iterator_direct_read_calls.fetch_add(1, std::memory_order_relaxed);
            EngineCounters::iterator_direct_read_bytes.fetch_add(result.size(), std::memory_order_relaxed);
            if (!st.ok()) { status_ = st; return false; }
            if (result.size() != buf_.size()) {
                status_ = Status::Corruption("truncated data block: " + r_->path_);
                return false;
            }
            // C.5: trailer 首字节 = 压缩类型（0/1/2）。
            ctype = static_cast<CompressionType>(static_cast<uint8_t>(buf_[h.size]));
            // CRC 校验覆盖落盘块体（压缩后或原始），与写端一致。
            uint32_t stored_crc;
            std::memcpy(&stored_crc, buf_.data() + h.size + 1, 4);
            if (stored_crc != CRC32C::Compute(buf_.data(), h.size)) {
                status_ = Status::Corruption("data block checksum mismatch: " + r_->path_);
                return false;
            }
            // 逻辑数据块工作量按块计；直接文件读取请求/返回字节另行统计，
            // 避免把迭代器的顺序读取遗漏在点查 ReadBlock 计数之外。
            EngineCounters::block_reads.fetch_add(1, std::memory_order_relaxed);
            EngineCounters::block_read_bytes.fetch_add(
                h.size + kBlockTrailerSize, std::memory_order_relaxed);
            buf_.resize(h.size);  // 剥掉 trailer，buf_ 只留落盘块体
            if (ctype != CompressionType::kNone) {
                // 压缩块: 解压到 buf_ 再解析 restart 数组。
                std::string decompressed;
                Status ds = DecompressBlock(
                    Slice(buf_.data(), h.size), ctype, 0, &decompressed);
                if (!ds.ok()) { status_ = ds; return false; }
                buf_ = std::move(decompressed);
            }
        }

        // 块尾 4B 为 restart 点个数；据此反推记录区上界 restarts_offset_。
        uint32_t num_restarts = 0;
        std::memcpy(&num_restarts, buf_.data() + buf_.size() - 4, 4);
        // 分支: 个数为 0 或数组放不下 → restart 区损坏。
        if (num_restarts == 0 || num_restarts > (buf_.size() - 4) / 4) {
            status_ = Status::Corruption("invalid restart array: " + r_->path_);
            return false;
        }
        restarts_offset_ = static_cast<uint32_t>(
            buf_.size() - 4 - num_restarts * 4);

        offset_ = 0;         // 记录游标复位到新块块首
        prev_key_.clear();   // 前缀压缩基准清空（新块首条必为全量 key）
        ++block_idx_;
        return true;
    }

    // 功能: 解码当前游标处的一条记录（前缀压缩还原完整 internal key），
    //       游标越过记录区末尾时自动加载下一块，实现跨块连续顺序遍历。
    // 原理: 块内记录 = varint32(shared/non_shared/value_len) + key 增量
    //   + value；完整 key = 上一条 key 的前 shared 字节 + non_shared 增量。
    //   每步只做一次 key 重建，prev_key_ 保存基准供下一条复用。
    // 返回: true 定位到一条记录；false 全部块读完（正常结束）或损坏
    //   （status_ 记错误，调用方须检查）。
    // 线程安全: 仅本迭代器所属线程调用。
    bool TableReader::Iterator::AdvanceEntry() {
        // 循环: 跨块推进——当前块记录区耗尽则加载下一块继续；加载失败
        // （读完或损坏）即退出。正常路径每轮解码一条记录后 return。
        while (true) {
            // 分支: 游标到达记录区上界 → 当前块消费完，换下一块。
            if (offset_ >= restarts_offset_) {
                if (!LoadBlock()) return false;
            }

            // 读三个 varint 头；任一截断即块损坏。
            std::string_view input(buf_.data() + offset_,
                restarts_offset_ - offset_);
            uint32_t shared = 0, non_shared = 0, value_len = 0;
            if (!GetVarint32(&input, &shared) ||
                !GetVarint32(&input, &non_shared) ||
                !GetVarint32(&input, &value_len)) {
                status_ = Status::Corruption("invalid data block entry header: " + r_->path_);
                return false;
            }

            // 分支: 头+key 增量+value 总长越过记录区 → 损坏长度拦截。
            size_t header_len = static_cast<size_t>(
                input.data() - (buf_.data() + offset_));
            if (offset_ + header_len + non_shared + value_len > restarts_offset_) {
                status_ = Status::Corruption("data block entry exceeds block: " + r_->path_);
                return false;
            }

            // 前缀压缩还原: 复用 key_ 成员缓冲拼出完整 internal key。
            // 原实现每条记录 new 一个 std::string（堆分配）+ prev_key_ 拷贝，
            // compaction 归并 160 万条时 malloc 是 run 阶段 1.2s 的主因。
            // 改为 key_.clear()+assign/append 复用，只保留 prev_key_ = key_
            // 一次廉价拷贝（~20B，前缀基准必需）。
            key_.clear();
            if (shared > 0) {
                // 分支: 共享长度超过上一条 key → 前缀基准损坏。
                if (shared > prev_key_.size()) {
                    status_ = Status::Corruption("invalid shared key prefix: " + r_->path_);
                    return false;
                }
                key_.assign(prev_key_.data(), shared);
            }
            key_.append(buf_.data() + offset_ + header_len, non_shared);

            // 分支: internal key 至少含 8B seq/type tag，不足即损坏。
            if (key_.size() < 8) {
                status_ = Status::Corruption("invalid internal key in data block: " + r_->path_);
                return false;
            }

            val_.assign(buf_.data() + offset_ + header_len + non_shared, value_len);

            // 从 key 尾部 tag 解出记录类型（值/删除标记），供归并丢弃判定。
            uint64_t tag = DecodeFixed64BE(key_.data() + key_.size() - 8);
            type_ = static_cast<ValueType>(tag & 0xFF);

            prev_key_ = key_;   // 更新前缀基准供下一条共享（复用容量）

            offset_ += static_cast<uint32_t>(header_len + non_shared + value_len);
            return true;
        }
    }

    // 功能: 前进到下一条记录；已无效（读完/出错）则保持无效（空操作）。
    void TableReader::Iterator::Next() {
        if (!valid_) return;
        valid_ = AdvanceEntry();
    }

    // 功能: 定位到第一个 user key >= target 的记录：索引二分（FindIndexPos 找
    //   最后一个块首 key <= target 的块）→ 加载该块 → 块内线性跳过到目标。
    //   线性跳过最多扫一块（块内 restart_interval 条量级），subcompaction 每段
    //   每 reader 一次 Seek，成本可接受；正确性与顺序扫描一致（AdvanceEntry 复用）。
    void TableReader::Iterator::Seek(const Slice& user_key) {
        status_ = Status::OK();
        valid_ = false;
        if (!r_->file_) {
            status_ = Status::IOError("SST file is not open: " + r_->path_);
            return;
        }
        if (r_->index_.empty()) return;
        // 索引二分：找最后一个块首 user key <= target 的块。
        const size_t idx = r_->FindIndexPos(user_key);
        if (idx >= r_->index_.size()) return;   // 目标超出表尾
        // 重置块游标到目标块并加载；失败（损坏）由 status_ 上报。
        block_idx_ = idx;
        if (!LoadBlock()) return;
        // 块内线性跳过到第一个 user key >= target 的记录（AdvanceEntry 跨块）。
        for (;;) {
            if (!AdvanceEntry()) return;   // 表尾或损坏（status_ 已置）
            if (UserKeyOf(Slice(key_)).compare(user_key) >= 0) {
                valid_ = true;
                return;
            }
        }
    }

    // ============================================================================
    // TableReader::OpenBatch（批量打开）
    //
    // 缺失的 SST 引用在结果中置 nullptr，交由恢复流程修复处理；
    // I/O 失败与损坏 SST 返回非 OK 状态，保留 MANIFEST 不动。
    //
    // 4 阶段并行：
    //   1. 打开所有 RandomAccessFile（缺失的标记 skipped）
    //   2. 并行读所有 Footer
    //   3. 并行读所有 Bloom+Index
    //   4. 逐个构造 TableReader（skipped 的跳过）
    //
    // 如果 valid_count == 0，直接返回 OK，results 全 nullptr。
    // ============================================================================

    // ============================================================================
// TableReader::OpenBatch（批量打开）
//
// 缺失的 SST 引用跳过；I/O 失败与损坏文件按错误处理。
// Footer 与 index/bloom 数据分两批重叠并行读取。
// ============================================================================
    // 功能: 批量并行打开多个 SST（启动恢复用）：stat 预检 → 批量读
    //       footer → 批量读 bloom+index → 内存构造读取器。
    // 原理: 把 N 个文件的串行 open+read 变成阶段化批量异步 I/O，启动
    //   耗时从 O(N×单次延迟) 降到 O(阶段数×批延迟)；后端不可用时回退
    //   逐个 Open（fallback），行为等价只是慢。
    // 参数: paths 待打开路径列表；cache 共享 block cache；results 出参，
    //   与 paths 一一对应（缺失项为 nullptr）。
    // 返回: OK（含全部缺失）/ IOError / Corruption。
    // 线程安全: 启动期单线程调用。
    Status TableReader::OpenBatch(
        const std::vector<std::string>& paths,
        std::shared_ptr<ShardedLRUCache> cache,
        std::vector<std::shared_ptr<TableReader>>* results) {

        results->assign(paths.size(), nullptr);
        if (paths.empty()) return Status::OK();

        // Ctx: 每个文件的阶段间上下文——句柄、footer 解出的元数据偏移、
        // 以及阶段 3 的 bloom+index 合并接收缓冲。
        struct Ctx {
            std::unique_ptr<RandomAccessFile> file;
            uint64_t file_number = 0;
            uint64_t file_size = 0;
            uint64_t index_off = 0, index_size = 0;
            uint64_t bloom_off = 0, bloom_size = 0;
            uint32_t meta_off = 0, meta_size = 0;   // meta block 指针（Footer 保留区）
            uint32_t bloom_crc = 0, index_crc = 0;   // Q2 非数据块 CRC（Footer [44..51]）
            bool meta_crc_present = false;
            std::string payload_buf;
        };
        std::vector<Ctx> ctxs(paths.size());
        std::vector<bool> skipped(paths.size(), false);  // 缺失文件标记（结果置 nullptr）
        std::vector<uint64_t> missing_numbers;           // 缺失文件号（汇总日志用）
        auto* fs = FileSystem::Default();

        // -------------------------------------------------------------------
        // 阶段 1：FileExists 预检 + 打开文件
        //
        // 缺失的文件只消耗一次 stat 系统调用（~10渭s），
        // 而不是一次 open 系统调用（~1ms）。
        // -------------------------------------------------------------------
        size_t valid_count = 0;  // 成功打开的文件数（0 则无需批量读）
        // 循环: 逐文件 stat 预检 + 打开；缺失（NotFound）标记 skipped
        // 继续，其他 I/O 错误立即失败；小于 footer 的文件判损坏。
        for (size_t i = 0; i < paths.size(); ++i) {
            ctxs[i].file_number = ParseFileNumberFromPath(paths[i]);

            // 分支: stat 先探存在性——缺失只花一次 stat，不付出 open 成本。
            Status exists = fs->FileExists(paths[i]);
            if (exists.IsNotFound()) {
                skipped[i] = true;
                missing_numbers.push_back(ctxs[i].file_number);
                continue;
            }
            if (!exists.ok())
                return Status::IOError("check SST existence " + paths[i] + ": " +
                    exists.ToString());

            Status st = fs->NewRandomAccessFile(paths[i], &ctxs[i].file);
            // 分支: stat 与 open 之间文件被删（竞态）同样按缺失处理。
            if (st.IsNotFound()) {
                skipped[i] = true;
                missing_numbers.push_back(ctxs[i].file_number);
                continue;
            }
            if (!st.ok())
                return Status::IOError("open SST " + paths[i] + ": " + st.ToString());

            ctxs[i].file_size = ctxs[i].file->Size();
            if (ctxs[i].file_size < kFooterSize)
                return Status::Corruption("SST is too small: " + paths[i]);
            ++valid_count;
        }

        // 汇总日志：一行打印所有缺失，而不是逐行
        if (!missing_numbers.empty()) {
            std::fprintf(stderr,
                "[OpenBatch] %zu missing: [", missing_numbers.size());
            for (size_t i = 0; i < missing_numbers.size(); ++i) {
                std::fprintf(stderr, "%s%llu",
                    i == 0 ? "" : ",",
                    (unsigned long long)missing_numbers[i]);
            }
            std::fprintf(stderr, "]\n");
        }

        // 分支: 全部缺失 → 无可读文件，直接 OK（results 全 nullptr，
        // 缺失与否的裁决交给 Recover）。
        if (valid_count == 0) {
            std::fprintf(stderr, "[OpenBatch] no valid files (all %zu missing)\n",
                paths.size());
            return Status::OK();
        }

        auto* backend = AsyncIOBackend::Default();

        // fallback: 异步后端不可用时的回退——逐个走单文件 Open（串行
        // open+read），语义与批量路径一致，仅性能退化。
        auto fallback = [&]() -> Status {
            size_t loaded = 0;
            // 循环: 跳过缺失项，逐个打开；解析失败即报损坏。
            for (size_t i = 0; i < paths.size(); ++i) {
                if (skipped[i]) continue;
                (*results)[i] = Open(paths[i], cache);
                if (!(*results)[i])
                    return Status::Corruption("cannot parse SST: " + paths[i]);
                ++loaded;
            }
            std::fprintf(stderr, "[OpenBatch] fallback loaded %zu/%zu\n",
                loaded, paths.size());
            return Status::OK();
        };

        // run_batch: 一批异步请求的公共执行器——Submit → Wait 全部完成
        // → 校验完成数/文件下标/逐项状态；任一异常带阶段名报错。
        auto run_batch = [&](const std::vector<AsyncIOBackend::Request>& reqs,
            const char* stage) -> Status {
            if (reqs.empty()) return Status::OK();
            Status st = backend->Submit(reqs);
            if (!st.ok()) return Status::IOError(std::string(stage) + " submit: " +
                st.ToString());

            std::vector<uint64_t> completed;
            std::vector<Status> statuses;
            st = backend->Wait(static_cast<unsigned>(reqs.size()), &completed, &statuses);
            if (!st.ok()) return Status::IOError(std::string(stage) + " wait: " +
                st.ToString());
            if (completed.size() != reqs.size() || statuses.size() != reqs.size())
                return Status::IOError(std::string(stage) + " returned incomplete results");

            // 循环: 逐项核对完成事件——user_data（文件下标）越界或读
            // 失败都视为硬错误（批量路径不容忍部分失败）。
            for (size_t i = 0; i < statuses.size(); ++i) {
                if (completed[i] >= paths.size())
                    return Status::Corruption(std::string(stage) +
                        " returned an invalid file index");
                if (!statuses[i].ok())
                    return Status::IOError(std::string(stage) + " read " +
                        paths[static_cast<size_t>(completed[i])] + ": " +
                        statuses[i].ToString());
            }
            return Status::OK();
        };

        // 分支: 无异步后端 → 走串行回退路径。
        if (!backend) return fallback();

        // -------------------------------------------------------------------
        // 阶段 2：并行读 Footer
        // -------------------------------------------------------------------
        {
            std::vector<AsyncIOBackend::Request> reqs;
            std::vector<std::string> footers(paths.size());  // 每文件 kFooterSize 字节 footer 接收缓冲
            reqs.reserve(valid_count);
            // 循环: 为每个有效文件组装尾读 kFooterSize 字节的请求（user_data=文件下标）。
            for (size_t i = 0; i < paths.size(); ++i) {
                if (skipped[i]) continue;
                footers[i].resize(kFooterSize);
                AsyncIOBackend::Request req;
                req.file = ctxs[i].file.get();
                req.offset = ctxs[i].file_size - kFooterSize;
                req.buf = footers[i].data();
                req.len = kFooterSize;
                req.user_data = static_cast<uint64_t>(i);
                reqs.push_back(std::move(req));
            }

            Status read_st = run_batch(reqs, "footer");
            if (!read_st.ok()) return read_st;

            // 循环: 逐文件解析 footer（布局与 ParseMeta 相同，磁盘格式
            // 禁改）：magic 不符或元数据区间越界即判损坏。
            for (size_t i = 0; i < paths.size(); ++i) {
                if (skipped[i]) continue;
                const char* f = footers[i].data();
                uint32_t magic;
                std::memcpy(&ctxs[i].index_off, f, 8);
                std::memcpy(&ctxs[i].index_size, f + 8, 8);
                std::memcpy(&ctxs[i].bloom_off, f + 16, 8);
                std::memcpy(&ctxs[i].bloom_size, f + 24, 8);
                std::memcpy(&magic, f + 32, 4);
                // Meta block 指针（Footer 保留区 [36..43]）
                std::memcpy(&ctxs[i].meta_off, f + 36, 4);
                std::memcpy(&ctxs[i].meta_size, f + 40, 4);
                // Q2 非数据块 CRC（[44..51]）
                std::memcpy(&ctxs[i].bloom_crc, f + 44, 4);
                std::memcpy(&ctxs[i].index_crc, f + 48, 4);
                const uint64_t footer_offset = ctxs[i].file_size - kFooterSize;
                if (magic != kSSTMagic ||
                    (ctxs[i].meta_off == 0) != (ctxs[i].meta_size == 0) ||
                    ctxs[i].index_off > footer_offset ||
                    ctxs[i].index_size > footer_offset - ctxs[i].index_off ||
                    ctxs[i].bloom_off > ctxs[i].index_off ||
                    ctxs[i].bloom_size != ctxs[i].index_off - ctxs[i].bloom_off ||
                    !InRange(ctxs[i].index_off, ctxs[i].index_size, ctxs[i].file_size) ||
                    !InRange(ctxs[i].bloom_off, ctxs[i].bloom_size, ctxs[i].file_size))
                    return Status::Corruption("invalid SST footer: " + paths[i]);
                ctxs[i].meta_crc_present = false;
                if (ctxs[i].meta_off != 0) {
                    if (!InRange(ctxs[i].meta_off, ctxs[i].meta_size, ctxs[i].file_size))
                        return Status::Corruption("invalid SST meta bounds: " + paths[i]);
                    const uint64_t meta_end =
                        static_cast<uint64_t>(ctxs[i].meta_off) + ctxs[i].meta_size;
                    if (meta_end == ctxs[i].bloom_off) {
                        ctxs[i].meta_crc_present = false; // 旧格式文件
                    }
                    else if (meta_end + kBlockTrailerSize == ctxs[i].bloom_off) {
                        ctxs[i].meta_crc_present = true;
                    }
                    else {
                        return Status::Corruption("invalid SST meta trailer: " + paths[i]);
                    }
                    const uint64_t stored_size = static_cast<uint64_t>(ctxs[i].meta_size) +
                        (ctxs[i].meta_crc_present ? kBlockTrailerSize : 0);
                    if (!InRange(ctxs[i].meta_off, stored_size, ctxs[i].file_size))
                        return Status::Corruption("SST meta trailer out of bounds: " + paths[i]);
                }
                const uint64_t index_padding = footer_offset -
                    ctxs[i].index_off - ctxs[i].index_size;
                if (index_padding != 0 &&
                    (ctxs[i].meta_off == 0 || ctxs[i].meta_crc_present ||
                        index_padding > kBlockTrailerSize))
                    return Status::Corruption("unexpected bytes between SST Index and Footer: " +
                        paths[i]);
            }

        }

        // -------------------------------------------------------------------
        // 阶段 3：并行读 Bloom + Index
        // -------------------------------------------------------------------
        {
            std::vector<AsyncIOBackend::Request> reqs;
            reqs.reserve(valid_count);
            std::vector<uint64_t> payload_starts(paths.size(), 0);  // 各文件合并区起点

            // 循环: 每文件把 bloom 与 index 两个相邻区间合并成一次连续读
            // （[min(两起点), max(两终点))），减少请求数；区间非法判损坏。
            for (size_t i = 0; i < paths.size(); ++i) {
                if (skipped[i]) continue;
                uint64_t start = std::min(ctxs[i].bloom_off, ctxs[i].index_off);
                uint64_t end = std::max(ctxs[i].bloom_off + ctxs[i].bloom_size,
                    ctxs[i].index_off + ctxs[i].index_size);
                if (end < start || end - start > (std::numeric_limits<size_t>::max)())
                    return Status::Corruption("invalid SST payload range: " + paths[i]);
                size_t len = static_cast<size_t>(end - start);
                payload_starts[i] = start;
                ctxs[i].payload_buf.resize(len);
                if (len == 0) continue;  // 空元数据（无 bloom 无 index）不发请求

                AsyncIOBackend::Request req;
                req.file = ctxs[i].file.get();
                req.offset = start;
                req.buf = ctxs[i].payload_buf.data();
                req.len = len;
                req.user_data = static_cast<uint64_t>(i);
                reqs.push_back(std::move(req));
            }

            Status read_st = run_batch(reqs, "index/bloom");
            if (!read_st.ok()) return read_st;

            size_t loaded = 0;
            // 循环: 阶段 4——用已读入的元数据在内存构造 TableReader
            // （不再发磁盘请求）；InitFromPayload 失败判损坏。
            for (size_t i = 0; i < paths.size(); ++i) {
                if (skipped[i]) continue;

                auto tr = std::shared_ptr<TableReader>(
                    new TableReader(paths[i], ctxs[i].file_number, cache,
                        std::move(ctxs[i].file)));
                tr->file_size_ = ctxs[i].file_size;
                tr->bloom_off_ = ctxs[i].bloom_off;
                tr->bloom_size_ = ctxs[i].bloom_size;
                tr->data_end_ = std::min<uint64_t>(
                    ctxs[i].meta_off != 0 ? ctxs[i].meta_off : ctxs[i].bloom_off,
                    ctxs[i].file_size);
                tr->meta_off_ = ctxs[i].meta_off;
                tr->meta_size_ = ctxs[i].meta_size;
                tr->meta_crc_present_ = ctxs[i].meta_crc_present;

                if (!tr->InitFromPayload(ctxs[i].payload_buf, payload_starts[i],
                    ctxs[i].bloom_off, ctxs[i].bloom_size,
                    ctxs[i].index_off, ctxs[i].index_size,
                    ctxs[i].bloom_crc, ctxs[i].index_crc))
                    return Status::Corruption("invalid SST index or bloom data: " + paths[i]);
                tr->EnsureMetaLoaded();
                if (!tr->meta_status_.ok()) return tr->meta_status_;
                (*results)[i] = std::move(tr);
                ++loaded;
            }

            std::fprintf(stderr, "[OpenBatch] loaded %zu/%zu\n",
                loaded, paths.size());
        }

        return Status::OK();
    }

    // ============================================================================
    // TableReader::InitFromPayload（从已读缓冲初始化）
    //
    // payload_buf 是 [payload_start, payload_start + payload_buf.size())
    // 的内容；bloom 和 index 是其中的子区间，按绝对偏移 - payload_start 定位。
    // ============================================================================
    // 功能: 从 OpenBatch 已读入的合并缓冲中解析 bloom 与 index（零额外
    //       磁盘 I/O），校验规则与 ParseMeta 完全一致。
    // 参数: payload_buf 合并区字节；payload_start 该区在文件中的绝对
    //   起点；bloom/index 的 off/size 为文件绝对偏移（换算成相对偏移取子区）；
    //   bloom_crc/index_crc 为 footer 中的非数据块 CRC（Q2，0=空区跳过）。
    // 返回: true 成功；false=子区间越界/索引未精确消费完/索引项损坏。
    // 线程安全: 仅打开期调用一次。
    bool TableReader::InitFromPayload(const std::string& payload_buf,
        uint64_t payload_start,
        uint64_t bloom_off, uint64_t bloom_size,
        uint64_t index_off, uint64_t index_size,
        uint32_t bloom_crc, uint32_t index_crc) {
        index_off_ = index_off;
        index_size_ = index_size;
        bloom_off_ = bloom_off;
        bloom_size_ = bloom_size;
        bloom_crc_ = bloom_crc;
        index_crc_ = index_crc;
        // 分支: 有 bloom 子区 → 校验相对偏移落在缓冲内后构造过滤器。
        if (bloom_size > 0) {
            if (bloom_off < payload_start) return false;
            uint64_t rel = bloom_off - payload_start;
            if (rel > payload_buf.size() || bloom_size > payload_buf.size() - rel)
                return false;
            // Q2: 校验 bloom 区 CRC（footer 中的 bloom_crc32c），位翻转 fail-closed。
            if (bloom_crc != 0 &&
                CRC32C::Compute(payload_buf.data() + rel, bloom_size) != bloom_crc)
                return false;
            bloom_ = BloomFilter(payload_buf.substr(rel, bloom_size));
        }

        // 分支: 有 index 子区 → 逐项解析（与 ParseMeta 同一套格式与校验，
        // 磁盘格式禁改，test_p1 逐字节守护）。
        if (index_size > 0) {
            if (index_off < payload_start) return false;
            uint64_t rel = index_off - payload_start;
            if (rel > payload_buf.size() || index_size > payload_buf.size() - rel)
                return false;
            // Q2: 校验 index 区 CRC（footer 中的 index_crc32c），位翻转 fail-closed。
            if (index_crc != 0 &&
                CRC32C::Compute(payload_buf.data() + rel, index_size) != index_crc)
                return false;

            const char* p = payload_buf.data() + rel;
            const char* lim = p + index_size;
            // 循环: 逐项消费 20B 定长头 + klen 字节 ikey。写端精确铺满，
            // 消费不完或 klen 越界都是损坏（与 ParseMeta 同一判据）。
            while (p + 20 <= lim) {
                uint32_t klen;
                BlockHandle h;
                std::memcpy(&klen, p, 4);
                std::memcpy(&h.offset, p + 4, 8);
                std::memcpy(&h.size, p + 12, 8);
                p += 20;

                // 分支: klen 超出剩余 → 损坏，拒绝打开（禁止截断后当正常索引）。
                if (static_cast<uint64_t>(klen) >
                    static_cast<uint64_t>(lim - p))
                    return false;
                // 分支: 防溢出 + 块必须落在数据区内，否则判损坏。
                if (h.size > (std::numeric_limits<uint64_t>::max)() - kBlockTrailerSize ||
                    !InRange(h.offset, h.size + kBlockTrailerSize, data_end_))
                    return false;
                index_.push_back({ std::string(p, klen), h });
                p += klen;
            }
            if (p != lim) return false;
        }

        num_entries_ = index_.size();
        return ValidateIndexLayout();
    }

    // 在 ParseMeta 与 OpenBatch 解析后校验同一套索引不变量。
    // 有序的 separator 数组与无空洞的 handle 序列，是二分点查与
    // 顺序迭代覆盖每个数据块的前提。
    bool TableReader::ValidateIndexLayout() const {
        if (index_.empty()) {
            // 普通空 SST 没有数据区。仅含 meta 的 SST 预留恰好 1 个前缀字节，
            // 因为 Footer 以 meta_off==0 表示「无 meta」。
            return meta_off_ == 0 ? data_end_ == 0 : data_end_ == 1;
        }

        uint64_t expected_offset = 0;
        std::string previous_key;
        bool have_previous = false;
        for (const auto& entry : index_) {
            const Slice key(entry.ikey.data(), entry.ikey.size());
            if (key.size() < 8) return false;
            const uint64_t sequence = SeqOf(key);
            if (sequence == 0 || sequence > kMaxAssignableSequenceNumber)
                return false;
            const ValueType type = TypeOf(key);
            if (type != ValueType::kDeletion && type != ValueType::kValue)
                return false;
            if (have_previous &&
                CompareInternal(Slice(previous_key), key) >= 0)
                return false;

            const BlockHandle& handle = entry.handle;
            if (handle.offset != expected_offset || handle.size == 0 ||
                handle.size > (std::numeric_limits<uint64_t>::max)() - kBlockTrailerSize)
                return false;
            const uint64_t stored_size = handle.size + kBlockTrailerSize;
            if (!InRange(handle.offset, stored_size, data_end_))
                return false;
            expected_offset += stored_size;
            previous_key = entry.ikey;
            have_previous = true;
        }
        return expected_offset == data_end_;
    }

    Status TableReader::ValidateIndexOnDisk(uint64_t* error_offset) const {
        // B15: 失败偏移定位到索引区内出错位置（区起点 + 已解析字节数）。
        const auto fail = [&](Status st, uint64_t parsed_bytes = 0) {
            if (error_offset) *error_offset = index_off_ + parsed_bytes;
            return st;
        };
        if (!file_)
            return fail(Status::IOError("SST index file is not open: " + path_));
        if (index_size_ > static_cast<uint64_t>(
                (std::numeric_limits<size_t>::max)()) ||
            !InRange(index_off_, index_size_, file_size_))
            return fail(Status::Corruption("SST index block is out of range: " + path_));
        if (index_size_ == 0) {
            if (!index_.empty())
                return fail(Status::Corruption(
                    "SST in-memory index has no on-disk bytes: " + path_));
            return Status::OK();
        }

        // index 块没有校验和。ParseMeta 在打开时已校验并保留条目，
        // 但完整性扫描不能把这份缓存副本当作「当前文件仍是同一索引」的证据。
        std::string index_data(static_cast<size_t>(index_size_), '\0');
        Slice result;
        Status st = file_->Read(index_off_, static_cast<size_t>(index_size_),
            &result, index_data.data());
        if (!st.ok()) return fail(std::move(st));
        if (result.size() != index_size_)
            return fail(Status::Corruption("short SST index read: " + path_));
        if (result.data() != index_data.data())
            std::memcpy(index_data.data(), result.data(), static_cast<size_t>(index_size_));

        const char* p = index_data.data();
        const char* const limit = p + index_data.size();
        for (const auto& expected : index_) {
            const uint64_t parsed = static_cast<uint64_t>(p - index_data.data());
            if (limit - p < 20)
                return fail(Status::Corruption(
                    "SST index entry disappeared on disk: " + path_), parsed);
            uint32_t key_size = 0;
            BlockHandle handle;
            std::memcpy(&key_size, p, sizeof(key_size));
            std::memcpy(&handle.offset, p + 4, sizeof(handle.offset));
            std::memcpy(&handle.size, p + 12, sizeof(handle.size));
            p += 20;
            if (static_cast<uint64_t>(key_size) >
                static_cast<uint64_t>(limit - p))
                return fail(Status::Corruption(
                    "truncated SST index key on disk: " + path_), parsed);
            if (key_size != expected.ikey.size() ||
                handle.offset != expected.handle.offset ||
                handle.size != expected.handle.size ||
                (key_size != 0 &&
                    std::memcmp(p, expected.ikey.data(), key_size) != 0))
                return fail(Status::Corruption(
                    "SST index bytes changed since open: " + path_), parsed);
            p += key_size;
        }
        if (p != limit)
            return fail(Status::Corruption(
                "SST index has unparsed on-disk entries: " + path_),
                static_cast<uint64_t>(p - index_data.data()));
        return Status::OK();
    }

    Status TableReader::ValidateFooterOnDisk(uint64_t* error_offset) const {
        // B15: 失败偏移定位到 Footer 区起点；文件不足 kFooterSize 时定位到文件头。
        const uint64_t footer_off = file_size_ >= kFooterSize
            ? file_size_ - kFooterSize : 0;
        const auto fail = [&](Status st) {
            if (error_offset) *error_offset = footer_off;
            return st;
        };
        if (!file_ || file_size_ < kFooterSize)
            return fail(Status::Corruption("SST footer is unavailable: " + path_));

        uint64_t current_size = 0;
        Status size_status = FileSystem::Default()->GetFileSize(path_, &current_size);
        if (!size_status.ok()) return fail(std::move(size_status));
        if (current_size != file_size_)
            return fail(Status::Corruption("SST file size changed since open: " + path_));

        char footer[kFooterSize];
        Slice result;
        Status st = file_->Read(file_size_ - kFooterSize, sizeof(footer), &result, footer);
        if (!st.ok()) return fail(std::move(st));
        if (result.size() != sizeof(footer))
            return fail(Status::Corruption("short SST footer read: " + path_));

        uint64_t index_off = 0, index_size = 0, bloom_off = 0, bloom_size = 0;
        uint32_t magic = 0, meta_off = 0, meta_size = 0;
        uint32_t bloom_crc = 0, index_crc = 0;
        std::memcpy(&index_off, footer, 8);
        std::memcpy(&index_size, footer + 8, 8);
        std::memcpy(&bloom_off, footer + 16, 8);
        std::memcpy(&bloom_size, footer + 24, 8);
        std::memcpy(&magic, footer + 32, 4);
        std::memcpy(&meta_off, footer + 36, 4);
        std::memcpy(&meta_size, footer + 40, 4);
        std::memcpy(&bloom_crc, footer + 44, 4);
        std::memcpy(&index_crc, footer + 48, 4);
        if (magic != kSSTMagic || index_off != index_off_ ||
            index_size != index_size_ || bloom_off != bloom_off_ ||
            bloom_size != bloom_size_ || meta_off != meta_off_ ||
            meta_size != meta_size_ || bloom_crc != bloom_crc_ ||
            index_crc != index_crc_)
            return fail(Status::Corruption("SST footer changed since open: " + path_));
        return Status::OK();
    }

    Status TableReader::ValidateFullIntegrity(std::string* smallest_ikey,
        std::string* largest_ikey, uint64_t* max_sequence,
        uint64_t* blocks_checked, uint64_t* first_error_offset) {
        if (smallest_ikey) smallest_ikey->clear();
        if (largest_ikey) largest_ikey->clear();
        if (max_sequence) *max_sequence = 0;
        if (blocks_checked) *blocks_checked = 0;
        // B15: 第一处物理错误的文件内偏移（区段起点）。
        const auto fail = [&](Status st, uint64_t offset) {
            if (first_error_offset) *first_error_offset = offset;
            return st;
        };
        uint64_t footer_error_offset = 0;
        Status footer_status = ValidateFooterOnDisk(&footer_error_offset);
        if (!footer_status.ok()) return fail(std::move(footer_status), footer_error_offset);
        uint64_t index_error_offset = 0;
        Status index_status = ValidateIndexOnDisk(&index_error_offset);
        if (!index_status.ok()) return fail(std::move(index_status), index_error_offset);
        EnsureMetaLoaded();
        if (!meta_status_.ok()) return fail(meta_status_, meta_off_);
        if (!ValidateIndexLayout())
            return fail(Status::Corruption("invalid SST index layout: " + path_), index_off_);

        // 重读磁盘上的 Bloom 字节，而不是信任打开时载入的副本。
        // 一次结构上看似合理的位翻转可能清除必需位，造成假阴性，
        // 从而在读取数据块之前就隐藏真实 key。
        BloomFilter verified_bloom;
        if (bloom_size_ != 0) {
            if (!file_ || !InRange(bloom_off_, bloom_size_, file_size_) ||
                bloom_size_ > static_cast<uint64_t>((std::numeric_limits<size_t>::max)()))
                return fail(Status::Corruption(
                    "SST Bloom block is out of range: " + path_), bloom_off_);
            std::string bloom_bytes(static_cast<size_t>(bloom_size_), '\0');
            Slice bloom_result;
            Status bloom_st = file_->Read(bloom_off_, static_cast<size_t>(bloom_size_),
                &bloom_result, bloom_bytes.data());
            if (!bloom_st.ok()) return fail(std::move(bloom_st), bloom_off_);
            if (bloom_result.size() != bloom_size_)
                return fail(Status::Corruption(
                    "short SST Bloom block read: " + path_), bloom_off_);
            if (bloom_result.data() != bloom_bytes.data())
                std::memcpy(bloom_bytes.data(), bloom_result.data(),
                    static_cast<size_t>(bloom_size_));
            verified_bloom = BloomFilter(std::move(bloom_bytes));
        }
        struct BloomValidationContext {
            const BloomFilter* filter;
            bool false_negative = false;
        } bloom_context{ &verified_bloom };
        const auto validate_bloom_key = [](const Slice& internal_key, void* opaque) -> bool {
            auto* context = static_cast<BloomValidationContext*>(opaque);
            if (!context->filter->Empty() &&
                !context->filter->MightContain(UserKeyOf(internal_key))) {
                context->false_negative = true;
                return false;
            }
            return true;
        };

        // 在同一次结构扫描中校验每个块的首/末 key 与 Bloom 成员关系，
        // 然后证明整个 SST 全局有序。
        std::string actual_smallest, previous_block_last;
        uint64_t actual_max_sequence = 0;
        uint64_t actual_blocks = 0;
        bool have_previous_block = false;
        for (const auto& entry : index_) {
            std::shared_ptr<Block> block;
            // 完整性扫描必须校验当前磁盘字节，
            // 而不是外部损坏之前可能残留的过时缓存 Block。
            Status st = ReadBlock(entry.handle, &block, /*bypass_cache=*/true);
            if (!st.ok()) return fail(std::move(st), entry.handle.offset);
            if (!block)
                return fail(Status::Corruption(
                    "SST data block is unavailable: " + path_), entry.handle.offset);

            std::string first_key, last_key;
            uint64_t block_max_sequence = 0;
            if (!block->ValidateStructure(&first_key, &last_key, &block_max_sequence,
                validate_bloom_key, &bloom_context)) {
                if (bloom_context.false_negative)
                    return fail(Status::Corruption(
                        "SST Bloom filter has a false negative: " + path_),
                        entry.handle.offset);
                return fail(Status::Corruption(
                    "invalid SST data block entry/restart structure: " + path_),
                    entry.handle.offset);
            }
            if (CompareInternal(Slice(first_key), Slice(entry.ikey)) != 0) {
                return fail(Status::Corruption(
                    "SST index separator does not match its data block: " + path_),
                    entry.handle.offset);
            }
            // 仅靠块内有序不够：若前一块的末尾 key 晚于下一块的首 key，
            // 索引二分可能把 key 路由到后面的块，从而静默隐藏前一处的副本。
            if (have_previous_block &&
                CompareInternal(Slice(previous_block_last), Slice(first_key)) >= 0) {
                return fail(Status::Corruption(
                    "SST data blocks overlap or regress in internal-key order: " + path_),
                    entry.handle.offset);
            }
            if (!have_previous_block) actual_smallest = first_key;
            previous_block_last = std::move(last_key);
            if (block_max_sequence > actual_max_sequence)
                actual_max_sequence = block_max_sequence;
            ++actual_blocks;
            have_previous_block = true;
        }
        std::string actual_largest = previous_block_last;

        // 仅含 meta 的 SST，以及位于点键范围之外的 tombstone/operand，
        // 与数据记录一样参与 Version 的文件重叠边界。
        auto include_meta_key = [&](const std::string& key) {
            const std::string low = MakeInternalKey(
                key, kMaxSequenceNumber, ValueType::kValue);
            const std::string high = MakeInternalKey(
                key, 0, ValueType::kDeletion);
            if (actual_smallest.empty()) {
                actual_smallest = low;
                actual_largest = high;
            }
            else {
                if (CompareUserKeys(UserKeyOf(Slice(actual_smallest)), Slice(key)) > 0)
                    actual_smallest = low;
                if (CompareUserKeys(UserKeyOf(Slice(actual_largest)), Slice(key)) < 0)
                    actual_largest = high;
            }
        };
        // 这里不要复用 EnsureMetaLoaded 的 call_once 缓存。普通读
        // 可能在外部磁盘故障前已解析过 MetaBlock；完整性扫描必须
        // 独立校验和解析当前磁盘字节。
        std::string verified_meta_payload;
        std::unique_ptr<MetaBlockReader> verified_meta_reader;
        Status meta_st = ReadMetaBlockFromDisk(
            &verified_meta_payload, &verified_meta_reader);
        if (!meta_st.ok()) return fail(std::move(meta_st), meta_off_);
        // 正常读路径使用由 meta_buf_ 支撑的 meta_reader_。新从磁盘读出的
        // payload 即使 CRC 有效也可能与缓存视图不同；应报告这一差异，
        // 而不是校验一个视图却服务另一个。
        if (verified_meta_payload != meta_buf_)
            return fail(Status::Corruption(
                "SST Meta bytes changed since open: " + path_), meta_off_);
        if (verified_meta_reader) {
            for (const auto& rt : verified_meta_reader->RangeTombstones()) {
                include_meta_key(rt.begin_key);
                include_meta_key(rt.end_key);
                if (rt.seq > actual_max_sequence) actual_max_sequence = rt.seq;
            }
            for (const auto& mo : verified_meta_reader->MergeOperands()) {
                include_meta_key(mo.user_key);
                if (mo.seq > actual_max_sequence) actual_max_sequence = mo.seq;
            }
        }

        if (smallest_ikey) *smallest_ikey = std::move(actual_smallest);
        if (largest_ikey) *largest_ikey = std::move(actual_largest);
        if (max_sequence) *max_sequence = actual_max_sequence;
        if (blocks_checked) *blocks_checked = actual_blocks;
        return Status::OK();
    }

    // 恢复只需证明 MANIFEST 区间覆盖此 SST 表示的所有 user key。
    // 更宽的区间是保守的并兼容旧写入端；更窄的区间可能使 Version
    // 候选选择跳过真实记录。
    Status TableReader::ValidateKeyRange(const std::string& manifest_smallest_ikey,
        const std::string& manifest_largest_ikey,
        const std::string& manifest_meta_smallest_user,
        const std::string& manifest_meta_largest_user,
        uint64_t manifest_last_sequence, uint64_t file_last_sequence) const {
        if (!ValidateIndexLayout())
            return Status::Corruption("invalid SST index layout while validating MANIFEST range: " + path_);

        // MANIFEST 存的是 internal-key 边界，而不是任意字节串。
        // sequence 字段按构造是 56 位；为保守的仅 meta 区间有意允许
        // 端点哨兵（seq=0 与 kMaxSequenceNumber），但 type 字节
        // 与全序必须仍在 internal-key 域内。
        const Slice manifest_smallest(manifest_smallest_ikey);
        const Slice manifest_largest(manifest_largest_ikey);
        const auto valid_boundary = [](const Slice& key) noexcept {
            if (key.size() < 8) return false;
            const ValueType type = TypeOf(key);
            return type == ValueType::kDeletion || type == ValueType::kValue;
        };
        if (!valid_boundary(manifest_smallest) || !valid_boundary(manifest_largest))
            return Status::Corruption(
                "MANIFEST SST range contains an invalid internal-key boundary: " + path_);
        if (CompareInternal(manifest_smallest, manifest_largest) > 0)
            return Status::Corruption(
                "MANIFEST SST smallest internal key exceeds largest internal key: " + path_);

        std::string actual_smallest_user;
        std::string actual_largest_user;
        bool have_actual_key = false;
        // B16：从下面已读的块/meta（首/末数据块 + MetaBlock）采样
        // 最大记录序号。采样契约见头文件；全量覆盖由 ValidateFullIntegrity 负责。
        uint64_t sampled_max_sequence = 0;

        if (!index_.empty()) {
            std::shared_ptr<Block> first_block;
            Status st = ReadBlock(index_.front().handle, &first_block,
                /*bypass_cache=*/true);
            if (!st.ok()) return st;
            if (!first_block)
                return Status::Corruption("SST first data block is unavailable: " + path_);

            std::string first_internal, first_last;
            uint64_t first_max_sequence = 0;
            if (!first_block->ValidateStructure(&first_internal, &first_last,
                    &first_max_sequence) ||
                CompareInternal(Slice(first_internal), Slice(index_.front().ikey)) != 0)
                return Status::Corruption("SST first block disagrees with its index: " + path_);
            sampled_max_sequence = first_max_sequence;

            const Slice first_user = UserKeyOf(Slice(first_internal));
            actual_smallest_user.assign(first_user.data(), first_user.size());
            have_actual_key = true;

            if (index_.size() == 1) {
                const Slice last_user = UserKeyOf(Slice(first_last));
                actual_largest_user.assign(last_user.data(), last_user.size());
            }
            else {
                std::shared_ptr<Block> last_block;
                st = ReadBlock(index_.back().handle, &last_block,
                    /*bypass_cache=*/true);
                if (!st.ok()) return st;
                if (!last_block)
                    return Status::Corruption("SST last data block is unavailable: " + path_);

                std::string last_first, last_internal;
                uint64_t last_max_sequence = 0;
                if (!last_block->ValidateStructure(&last_first, &last_internal,
                        &last_max_sequence) ||
                    CompareInternal(Slice(last_first), Slice(index_.back().ikey)) != 0)
                    return Status::Corruption("SST last block disagrees with its index: " + path_);
                if (last_max_sequence > sampled_max_sequence)
                    sampled_max_sequence = last_max_sequence;
                const Slice last_user = UserKeyOf(Slice(last_internal));
                actual_largest_user.assign(last_user.data(), last_user.size());
            }
        }

        // 校验当前磁盘上的 MetaBlock，而不是信任可能先前缓存的解析结果。
        // range 端点与仅 merge 的 key 即使没有数据块中的点记录，
        // 也会扩大 Version 区间。
        std::string meta_payload;
        std::unique_ptr<MetaBlockReader> meta_reader;
        Status meta_st = ReadMetaBlockFromDisk(&meta_payload, &meta_reader);
        if (!meta_st.ok()) return meta_st;

        const auto include_meta_key = [&](const std::string& key) {
            if (!have_actual_key) {
                actual_smallest_user = key;
                actual_largest_user = key;
                have_actual_key = true;
                return;
            }
            if (CompareUserKeys(Slice(actual_smallest_user), Slice(key)) > 0)
                actual_smallest_user = key;
            if (CompareUserKeys(Slice(actual_largest_user), Slice(key)) < 0)
                actual_largest_user = key;
        };
        if (meta_reader) {
            for (const auto& tombstone : meta_reader->RangeTombstones()) {
                include_meta_key(tombstone.begin_key);
                include_meta_key(tombstone.end_key);
                if (tombstone.seq > sampled_max_sequence)
                    sampled_max_sequence = tombstone.seq;
            }
            for (const auto& operand : meta_reader->MergeOperands()) {
                include_meta_key(operand.user_key);
                if (operand.seq > sampled_max_sequence)
                    sampled_max_sequence = operand.seq;
            }
        }

        if (!have_actual_key)
            return Status::Corruption(
                "MANIFEST references an empty SST with no data or metadata keys: " + path_);

        const Slice manifest_smallest_user = UserKeyOf(manifest_smallest);
        const Slice manifest_largest_user = UserKeyOf(manifest_largest);
        // Q5 数据/元数据范围分离：有效 MANIFEST 区间 = 数据范围 ∪ meta 范围。
        // smallest/largest 是数据范围，meta 范围经 tag10 单独持久化；校验须用
        // 并集，否则宽 range tombstone 跨出数据范围时会被误判「MANIFEST 区间
        // 排除 on-disk meta 键」而拒开。
        Slice eff_smallest = manifest_smallest_user;
        Slice eff_largest = manifest_largest_user;
        if (!manifest_meta_smallest_user.empty() &&
            CompareUserKeys(Slice(manifest_meta_smallest_user), eff_smallest) < 0)
            eff_smallest = Slice(manifest_meta_smallest_user);
        if (!manifest_meta_largest_user.empty() &&
            CompareUserKeys(Slice(manifest_meta_largest_user), eff_largest) > 0)
            eff_largest = Slice(manifest_meta_largest_user);
        if (CompareUserKeys(eff_smallest, Slice(actual_smallest_user)) > 0)
            return Status::Corruption("MANIFEST SST smallest key excludes on-disk data/meta: " + path_);
        if (CompareUserKeys(eff_largest, Slice(actual_largest_user)) < 0)
            return Status::Corruption("MANIFEST SST largest key excludes on-disk data/meta: " + path_);

        // B16：采样的序号交叉校验（错误文案与 VerifyIntegrity(kLiveSst)
        // 的全量扫描一致，以保持诊断一致）。记录比文件自身的 last_sequence
        // 更新，说明 tag6 元数据对文件撒谎；记录比 MANIFEST LastSequence
        // 更新，说明 Version 会暴露恢复锚点未覆盖的写入。
        // 0 = 未知（无 tag6 的旧记录 / 空库），跳过该边界。
        if (file_last_sequence != 0 && sampled_max_sequence > file_last_sequence)
            return Status::Corruption(
                "SST last_sequence is below an on-disk record: " + path_);
        if (manifest_last_sequence != 0 && sampled_max_sequence > manifest_last_sequence)
            return Status::Corruption(
                "SST record sequence exceeds MANIFEST LastSequence: " + path_);
        return Status::OK();
    }

    // 读取并校验一份新的磁盘 MetaBlock。返回的 reader 独立保存
    // 解析出的字符串；payload 保持存活以支撑其 Slice 视图。
    Status TableReader::ReadMetaBlockFromDisk(std::string* payload,
        std::unique_ptr<MetaBlockReader>* reader) const {
        if (!payload || !reader)
            return Status::InvalidArgument("null MetaBlock verification output");
        payload->clear();
        reader->reset();
        if (meta_off_ == 0) return Status::OK();
        if (!file_) return Status::IOError("SST file is not open: " + path_);

        const uint64_t read_size = static_cast<uint64_t>(meta_size_) +
            (meta_crc_present_ ? kBlockTrailerSize : 0);
        if (read_size > static_cast<uint64_t>((std::numeric_limits<size_t>::max)()) ||
            !InRange(meta_off_, read_size, file_size_))
            return Status::Corruption("SST meta block is out of range: " + path_);

        std::string stored(static_cast<size_t>(read_size), '\0');
        Slice result;
        Status st = file_->Read(meta_off_, static_cast<size_t>(read_size),
            &result, stored.data());
        if (!st.ok()) return st;
        if (result.size() != read_size)
            return Status::Corruption("short SST meta block read");

        if (result.data() != stored.data())
            std::memcpy(stored.data(), result.data(), static_cast<size_t>(read_size));
        payload->assign(stored.data(), meta_size_);
        if (meta_crc_present_) {
            const char* trailer = stored.data() + meta_size_;
            if (static_cast<uint8_t>(trailer[0]) !=
                static_cast<uint8_t>(CompressionType::kNone))
                return Status::Corruption("unsupported SST meta compression type");
            uint32_t expected_crc = 0;
            std::memcpy(&expected_crc, trailer + 1, sizeof(expected_crc));
            if (CRC32C::Compute(payload->data(), payload->size()) != expected_crc)
                return Status::Corruption("SST meta block CRC32C mismatch");
        }

        *reader = std::make_unique<MetaBlockReader>(
            Slice(payload->data(), payload->size()));
        if (!(*reader)->Valid()) {
            reader->reset();
            payload->clear();
            return Status::Corruption("invalid SST meta block payload");
        }
        return Status::OK();
    }

    // Meta block 懒加载: 普通读路径只解析一次，避免重复 I/O。
    void TableReader::EnsureMetaLoaded() {
        std::call_once(meta_load_once_, [this] {
            Status st = ReadMetaBlockFromDisk(&meta_buf_, &meta_reader_);
            if (!st.ok()) {
                meta_reader_.reset();
                meta_buf_.clear();
                meta_status_ = st;
            }
        });
    }
    uint64_t TableReader::MetaIsCoveredByRangeTombstone(const Slice& key,
        uint64_t snap_seq) {
        EnsureMetaLoaded();
        if (!meta_reader_) return 0;
        return meta_reader_->IsCoveredByRangeTombstone(key, snap_seq);
    }

    bool TableReader::MetaCollectMergeOperands(const Slice& user_key,
        uint64_t snap_seq, uint64_t min_seq, std::vector<MergeOperand>* out) {
        EnsureMetaLoaded();
        if (!meta_reader_) return false;
        return meta_reader_->CollectMergeOperands(user_key, snap_seq, min_seq, out);
    }

    const std::vector<RangeTombstone>* TableReader::MetaRangeTombstones() {
        EnsureMetaLoaded();
        if (!meta_reader_) return nullptr;
        return &meta_reader_->RangeTombstones();
    }

    const std::vector<MergeOperand>* TableReader::MetaMergeOperands() {
        EnsureMetaLoaded();
        if (!meta_reader_) return nullptr;
        return &meta_reader_->MergeOperands();
    }

} // namespace lsm
