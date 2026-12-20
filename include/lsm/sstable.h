// ============================================================================
// 文件: include/lsm/sstable.h
// 模块: SSTable 构建与读取（TableBuilder / TableReader）
// 职责: TableBuilder 把有序内部键流写成 SST 文件；TableReader 提供点查（Get）、
//   顺序迭代（Iterator）、批量打开（OpenBatch）与数据块预取（PrefetchDataBlocks）。
//
// 设计要点:
//   - 磁盘布局: 数据块序列 + 可选 Meta payload/trailer + Bloom + Index + Footer(52B)。
//     DataBlock 与新格式 Meta block 均使用 5 字节 trailer（1B 类型 + 4B CRC32C）。
//     旧 SST 的 Meta payload 紧邻 Bloom、无 trailer；读端按 Footer 偏移关系识别。
//   - 读路径: Bloom 先挡不存在的 key → 索引二分定位块 → block cache 命中或
//     读盘校验 crc → 块内 Seek；ReadBlock 用 eager Insert 同锁拿 Block 句柄。
//   - OpenBatch: AsyncIOBackend 分两批并行读全部 Footer 与 Bloom+Index，
//     把 N 张表的数十次同步 pread 摊成 2 次批量异步 I/O（Recover 提速核心）。
//   - Iterator 顺序扫描自行读块（不经缓存），配合 PrefetchDataBlocks 把
//     后续数据块提前灌入缓存，随机读转顺序读。
// 性能相关: 块缓存命中免磁盘 I/O；Bloom 免无效读；批量打开决定重启耗时。
// 注意事项: 全部格式常量与布局为磁盘格式，禁止改动（有逐字节回归守护）。
//   TableBuilder 仅构建线程使用；TableReader 打开后元数据不可变，
//   Get/NewIterator 可多线程并发（底层缓存与文件读取自身线程安全）。
// ============================================================================
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>
#include "lsm/block.h"
#include "lsm/block_cache.h"
#include "lsm/bloom.h"
#include "lsm/compression.h"
#include "lsm/env.h"
#include "lsm/internal_key.h"
#include "lsm/meta_block.h"
#include "lsm/options.h"
#include "lsm/slice.h"
#include "lsm/status.h"

namespace lsm {

    class AsyncIOBackend;
    class RateLimiter;
    struct FilterTelemetry;

    // ============================================================================
    // SSTable 布局：
    //   [DataBlock 0][DataBlock 1]...[DataBlock N-1]
    //   [Bloom Block]
    //   [Index Block]      : 每项 u32 klen | u64 block_offset | u64 block_size | ikey
    //   [Footer 52B]       : u64 index_off | u64 index_size
    //                        u64 bloom_off | u64 bloom_size | u32 magic
    //                        u32 meta_off | u32 meta_size
    //                        u32 bloom_crc32c | u32 index_crc32c（非数据块校验和）
    //
    // 每个 DataBlock 尾部有 5 字节 trailer：
    //   u8 compression_type(0=不压缩,1=LZ4,2=Zstd) | u32 crc32c
    //
    // C.5: compression_type 由 TableBuilder 按 Options::compression 决定写入；
    //   CRC 覆盖压缩后字节（trailer 保护的始终是落盘字节）。默认 kNone 时
    //   trailer[0]=0，与既有格式逐字节一致。旧文件 type=0 继续可读。
    //
    // Footer 共 52 字节（kFooterSize）：[0..31] 4 个 u64 区指针，[32..35] magic，
    // [36..43] u32 meta_off + meta_size（meta_off=0 表示无 Meta），
    // [44..47] bloom_crc32c、[48..51] index_crc32c——非数据块（Bloom/Index）的
    // CRC32C 校验和，覆盖各自区间的落盘字节，使正常打开路径即可发现元数据
    // 位翻转（此前 index/bloom 无校验和，只能靠全量扫描逐字节比对兜底）。
    // 以上全部为磁盘格式，禁止改动（有逐字节回归守护）。
    // ============================================================================

    // SST 魔数（Footer 偏移 32 处的 u32，小端字节序对应 "LSMS"）。
    // 磁盘格式，禁止改动（有逐字节回归守护）。
    constexpr uint32_t kSSTMagic = 0x4c534d53u;
    // 每数据块尾部 trailer 字节数 = 1B 压缩类型(0=不压缩,1=LZ4,2=Zstd) + 4B crc32c。
    // 磁盘格式，禁止改动（有逐字节回归守护）。
    constexpr size_t   kBlockTrailerSize = 5;
    // Footer 字节数 = 4 u64 区指针(32B) + magic(4B) + meta_off/meta_size(8B)
    // + bloom_crc32c(4B) + index_crc32c(4B)。磁盘格式，禁止改动。
    constexpr size_t   kFooterSize = 52;

    // ============================================================================
    // TableBuilder：构建 SSTable
    // ============================================================================
    // 线程安全: 非线程安全，仅由单个 flush/compaction 构建线程独占使用。
    class TableBuilder {
    public:
        // 功能: 创建输出文件；opt.write_buffer_bytes>0 时套 64KiB 级用户态写缓冲
        //   （P1-1，聚合小写减少系统调用，磁盘字节序列不变）。
        // 注意: 打开失败记入 error_，后续 Add 全部忽略，Finish 返回该错误。
        TableBuilder(const std::string& path, const Options& opt);
        ~TableBuilder();

        // 计划 C.2: 注入后台写限速器（可空=不限速）。须在 Add 前设置；
        // 每次块落盘前按块字节申请配额。裸指针，调用方保证生命周期覆盖
        // builder（DB 成员 rate_limiter_ 先于全部 builder 存活）。
        void SetRateLimiter(RateLimiter* limiter) noexcept { rate_limiter_ = limiter; }

        // 计划 C.5: 设置本表数据块压缩类型。须在 Add 前设置；每次块落盘
        // 时对块体尝试压缩，压缩获利则写压缩类型+压缩字节，否则回退 type=0。
        // 默认 kNone（不压缩，与既有格式逐字节一致）。
        void SetCompression(CompressionType type) noexcept { compression_ = type; }

        // 功能: 追加一条 (内部键, 值)；键必须按 CompareInternal 序非递减传入。
        // 原理: 写入当前数据块并累积 user_key 供 Bloom 批量哈希；块估算大小
        //   达 block_size 即 FlushDataBlock。ikey 长度 <8 记 InvalidArgument。
        void Add(const Slice& ikey, const Slice& value);
        // 功能: 收尾——落最后一块 → 批量哈希构建 Bloom（可选 LRNB 包装）→
        //   写 Index 块 → 写 52B Footer（含非数据块 CRC）→ Sync 并关闭文件。
        // 返回: 首个错误或 OK；幂等（重复调用返回缓存结果）。
        Status Finish();
        // 功能: 内容收尾但把设备落盘（Sync+关闭句柄）推迟到 SyncAndClose。
        // 原理: 本机实测 FlushFileBuffers(10MiB)≈38ms 是 flush 最大单项；
        //   多表一批构建时把各文件的设备同步集中到提交前一次执行，让同批
        //   脏页共享设备 flush 成本（组提交思路搬到 SST 落盘）。字节内容与
        //   Finish 完全一致；MANIFEST 登记前必须 SyncAndClose 成功，持久性
        //   顺序不变（数据先落盘 → 目录项固化 → 版本日志提交）。
        // 返回: 首个错误或 OK；幂等。之后必须调用 SyncAndClose 才算完整落盘。
        Status FinishUnsynced();
        // 功能: 完成 FinishUnsynced 推迟的设备落盘并关闭文件句柄。
        // 返回: 首个错误或 OK；幂等。未经 Finish/FinishUnsynced 直接调用报
        //   IOError（不变量守护）。
        Status SyncAndClose();

        size_t   NumEntries() const noexcept { return entries_; }   // 已写入条目数
        uint64_t ApproxSize() const noexcept { return offset_; }    // 已写字节数（含 trailer）

        // Meta block: range tombstone 和 merge operand 的独立存储。
        // 调用方在 Finish 前添加 meta 记录，Finish 时写入 SST。
        void AddRangeTombstone(const std::string& begin, const std::string& end, uint64_t seq);
        void AddMergeOperand(const std::string& key, const std::string& operand, uint64_t seq);

    private:
        // 索引项：每个数据块一条（首键 + 块位置）。
        struct IndexEntry {
            std::string ikey;      // 该块第一条内部键（索引二分依据）
            BlockHandle handle;    // 块体 (偏移,大小)，不含 trailer
        };

        // 功能: 把当前数据块 Finish 后连同 5 字节 trailer 写盘，登记索引项并
        //   Reset 复用块构建器；空块为无操作。返回: 写盘错误状态。
        Status FlushDataBlock();

        std::string                   path_;       // 输出文件路径（构造后不变）
        Options                       opt_;        // 配置副本（构造后不变）
        std::unique_ptr<WritableFile> file_;       // 输出句柄（可能被写缓冲装饰）
        RateLimiter*                  rate_limiter_ = nullptr;  // C.2 后台写限速（可空）
        CompressionType               compression_ = CompressionType::kNone;  // C.5 块压缩类型

        BlockBuilder                  data_block_; // 当前数据块构建器
        std::string                   pending_first_key_;  // 当前块首键（索引用）
        std::vector<IndexEntry>       index_;      // 已落盘各块的索引项
        std::vector<BlockHandle>      data_blocks_;  // 已落盘各块位置（与 index_ 平行）

        BloomBuilder                  bloom_;      // Bloom 构建器（收集哈希）
        std::string                   bloom_key_buffer_;   // 全部 user_key 连续字节
        std::vector<std::pair<size_t, size_t>> bloom_key_offsets_;  // 各 key 的 (偏移,长度)

        MetaBlockBuilder              meta_;       // Meta block：range tombstone 与 merge operand

        uint64_t                      offset_ = 0;     // 当前文件写偏移（字节）
        size_t                        entries_ = 0;    // 已写入条目数
        bool                          finished_ = false;  // Finish 幂等标志
        bool                          synced_ = false;    // 设备落盘完成标志
                                                          //（FinishUnsynced 推迟段）
        Status                        error_;        // 首个错误（粘性，后续 Add 忽略）
    };

    // ============================================================================
    // TableReader：读取 SSTable
    // ============================================================================
    // 线程安全: Open/ParseMeta 完成后元数据不可变；Get / NewIterator /
    // PrefetchDataBlocks 可多线程并发（缓存与平台文件读取自身线程安全）。
    class TableReader {
    public:
        // 功能: 打开单张 SST——打开文件、读 Footer 校验魔数、加载 Bloom 与索引。
        // 参数: path 文件路径（文件号从文件名解析）；cache 共享块缓存（可空）。
        // 返回: 成功返回共享读取器；打开失败或格式损坏返回 nullptr。
        static std::shared_ptr<TableReader> Open(
            const std::string& path,
            std::shared_ptr<ShardedLRUCache> cache,
            bool use_mmap = false,
            bool use_direct_io = false);

        // ========================================================================
        // OpenBatch：批量并行打开，用于 VersionSet::Recover
        //
        // 内部用 AsyncIOBackend 一次提交所有 Footer 读取，一次提交所有
        // Bloom+Index 读取。15 个 SST 从 45 次同步 pread 降到 2 次批量异步 I/O。
        //
        // results 与 paths 一一对应；缺失的文件对应槽位为 nullptr（跳过，
        // 由 Recover 统一判定修复）；现存文件 I/O 失败或损坏则整批返回错误
        // （不返回部分结果）。全部缺失时返回 OK、results 全 nullptr。
        // AsyncIOBackend 不可用时回退到逐个 Open；批量提交/等待失败直接报错。
        // ========================================================================
        static Status OpenBatch(
            const std::vector<std::string>& paths,
            std::shared_ptr<ShardedLRUCache> cache,
            std::vector<std::shared_ptr<TableReader>>* results);

        ~TableReader();

        // 点查结果：status 非 OK 表示 I/O/损坏；found=false 且 status OK
        // 表示本表不含该 key（Bloom 拒绝或块内未命中）。
        struct Result {
            Status      status;       // I/O / 校验错误状态
            bool        found = false;  // 是否命中该 user_key 的最新版本
            std::string value;        // 命中值（墓碑时为空）
            ValueType   type = ValueType::kValue;  // 命中记录类型（值/墓碑）
            uint64_t    seq = 0;      // 命中记录序列号（供与 range tombstone seq 比较）
        };

        // 功能: 在本表点查 user_key 在 snapshot_seq 快照下可见的最新版本。
        // 原理: Bloom 先挡（拒绝则零 I/O 返回）→ FindIndexPos 二分定位块 →
        //   ReadBlock（缓存命中或读盘+crc 校验）→ 用 (user_key, snapshot_seq,
        //   kValue) 探测键 Seek，命中第一条即 seq <= snapshot_seq 的最新版本；
        //   本块未命中再逐块补查后续块（多版本记录可能跨块切分，B.3）。
        //   命中的 user_key 与目标不等则视为未命中，并记假阳性遥测。
        // 参数: snapshot_seq 默认 kMaxSequenceNumber（无快照）——探测键与
        //   原「seq 取 56 位上限」完全一致，行为不变（B.3 守护）。
        // 返回: Result（found/type/value/status）。
        // 线程安全: const，可多线程并发；遥测计数为 relaxed 原子加。
        Result Get(const Slice& user_key,
            uint64_t snapshot_seq = kMaxSequenceNumber) const;

        // 功能: 仅检查 Bloom 过滤器是否可能包含该 key（不做 I/O）。
        // 原理: 调用 BloomFilter::MightContain，返回 false 表示 key 一定不在
        //   本表中（零假阴性），返回 true 表示可能存在（需进一步 I/O 确认）。
        //   空过滤器返回 true（保守放行）。
        // 用途: L0 并发 Bloom 预过滤——先并行检查所有 L0 文件的 Bloom，
        //   过滤出候选集，再只对候选集做 I/O，避免 Bloom 拒绝的文件阻塞 I/O 路径。
        // 遥测: 不更新遥测——遥测由 Get() 内部统一更新。Bloom 拒绝的文件
        //   不进入 Get()，其遥测由 RecordBloomReject() 递增。
        // 线程安全: const 方法，Bloom 构造后不可变，可多线程并发调用。
        bool BloomMayContain(const Slice& user_key) const {
            if (bloom_.Empty()) return true;
            return bloom_.MightContain(user_key);
        }

        // 功能: 记录一次 Bloom 拒绝到遥测计数器。
        // 用途: L0 预过滤路径中，Bloom 拒绝的文件不进入 Get()，但需要
        //   递增 lookups 和 bloom_rejects 计数器以保持统计口径一致。
        // 实现在 sstable.cpp（FilterTelemetry 完整定义在 metrics.h）。
        void RecordBloomReject() const;

        // 把尚未缓存的数据块通过 AsyncIOBackend 批量预读。
        // 单个块失败不会使整个预取失败；Submit/Wait 失败则返回错误。
        // 原理: 跳过已缓存/越界块，按 32 块窗口批量 Submit+Wait；逐块校验 crc。
        // C4 独立缓冲：启用后预取块只进本读取器的私有缓冲（prefetch_buf_），
        //   不灌共享 block cache——compaction 输入块每块只读一次，灌共享缓存
        //   只会挤掉点查热块；迭代器 LoadBlock 优先消费私有缓冲，消费即移除。
        //   未启用时保持旧行为（惰性 Insert 进共享缓存）。
        // 参数: backend 异步后端（空指针/空表为无操作）。
        // 线程安全: const 可并发调用预取（私有缓冲自带锁）；启用独立缓冲的
        //   读取器供 compaction 迭代器单线程消费。
        Status PrefetchDataBlocks(AsyncIOBackend* backend) const;

        // C4: 启用/关闭独立预取缓冲（compaction 输入专用）。启用后预取不再
        // 写共享 cache，迭代器从私有缓冲取块。应在创建迭代器前设置。
        void EnablePrivatePrefetch(bool enable) const {
            private_prefetch_.store(enable, std::memory_order_release);
        }

        // 功能: 挂接过滤器遥测（lookups/bloom_hits/rejects/false_positives/found）。
        // 注意: 裸指针，调用方保证生命周期；应在发布给读者前设置。
        void SetFilterTelemetry(FilterTelemetry* telemetry) noexcept {
            telemetry_ = telemetry;
        }

        // 表内顺序迭代器：按写入序（内部键升序）逐条前进，自动跨块。
        // 线程安全: 非线程安全，单个迭代器仅由一个线程使用；不同线程可各建各的。
        class Iterator {
        public:
            // 功能: 构造并定位到第一条 entry；文件未打开时置错误状态。
            // readahead_bytes>0 时顺序扫描一次多读后续字节，供紧接着的块复用。
            // 点查不走这里。0 保持逐块读取（DB 迭代器默认）。
            explicit Iterator(const TableReader* r, size_t readahead_bytes = 0);
            // 不预读首块。调用方紧接着 Seek，避免先读块 0 再丢掉。
            struct Deferred {};
            Iterator(const TableReader* r, Deferred);
            ~Iterator();
            Iterator(const Iterator&) = delete;
            Iterator& operator=(const Iterator&) = delete;

            bool Valid() const noexcept { return valid_; }   // 当前是否指向有效 entry
            // 当前完整内部键（含 tag）；指向内部缓冲，Next 后失效。
            Slice Key()      const noexcept { return { key_.data(), key_.size() }; }
            // 当前值；指向内部缓冲，Next 后失效。
            Slice Value()    const noexcept { return { val_.data(), val_.size() }; }
            ValueType Type() const noexcept { return type_; }   // 当前记录类型（值/墓碑）
            const Status& status() const noexcept { return status_; }  // 迭代中的首个错误
            // 功能: 前进一条；越过块尾自动加载下一块；到表尾或出错后 Valid=false。
            void Next();
            // 功能: 定位到第一个 user key >= target 的记录（subcompaction 分段
            //   起点用）：索引二分定位块 → 加载块 → 块内线性跳过到目标。
            //   未命中（target 超出表尾）后 Valid=false。
            void Seek(const Slice& user_key);

        private:
            // 功能: 解析下一条 entry（必要时先 LoadBlock），重建前缀压缩键，
            //   更新 key_/val_/type_/offset_。返回 false 表示表尾或损坏（置 status_）。
            bool AdvanceEntry();
            // 功能: 读入 block_idx_ 指向的数据块（直接读文件，不经块缓存），
            //   校验 trailer/crc/restart 数组后重置块内游标；失败置 status_。
            bool LoadBlock();

            const TableReader* r_;      // 宿主读取器（生命周期须覆盖迭代器）
            std::string buf_;           // 当前块字节缓冲（不含 trailer）
            uint32_t    restarts_offset_ = 0;  // 当前块 restart 数组起始偏移（字节）
            size_t      block_idx_ = 0; // 下一个待加载块的下标（已加载数）
            uint32_t    offset_ = 0;    // 当前块内解析游标（字节）
            std::string prev_key_;      // 上一条完整键（前缀压缩重建依据）
            std::string key_, val_;     // 当前键/值的稳定存储（Key()/Value() 指向此处）
            ValueType   type_ = ValueType::kValue;  // 当前记录类型
            Status      status_;        // 首个错误（粘性）
            bool        valid_ = false; // 当前位置有效性
            // 顺序扫描预读窗口。只在 compaction 构造时打开；窗口覆盖当前块
            // 之后的连续数据块，避免每个 4KB 块一次 read。
            size_t      readahead_bytes_ = 0;
            uint64_t    readahead_off_ = 0;
            std::string readahead_;
        };

        // 功能: 新建顺序迭代器（构造即定位首条）。宿主须存活至迭代器销毁。
        Iterator NewIterator() const { return Iterator(this); }

        // 注意: NumEntries 实为索引项数（= 数据块个数），并非记录条数；
        //   记录级计数仅 TableBuilder 侧有。元数据打开后不变，可并发读。
        size_t NumEntries() const noexcept { return num_entries_; }
        uint64_t FileSize() const noexcept { return file_size_; }      // 文件字节数
        uint64_t FileNumber() const noexcept { return file_number_; }  // 文件号（缓存键成分）
        const std::string& Path() const noexcept { return path_; }     // 文件路径
        // 首个数据块的文件内偏移（无数据块时 0）。恢复期范围校验失败时用于
        // 错误消息定位（与 IntegrityReport.first_error_offset 口径一致）。
        uint64_t FirstDataBlockOffset() const noexcept {
            return index_.empty() ? 0 : index_.front().handle.offset;
        }
        // 开销较大的离线校验器：读取每个数据块并校验其 CRC，同时确认磁盘上的
        // 每个索引分隔键都是对应块的实际首键。
        // 供 test_data_integrity / 诊断使用，不属于正常打开路径。
        // B15: first_error_offset（可选）在失败时回填第一处物理错误的文件内
        // 字节偏移（footer/index/Bloom/数据块/Meta 区段起点；无法定位时为 0）。
        Status ValidateFullIntegrity(std::string* smallest_ikey = nullptr,
            std::string* largest_ikey = nullptr,
            uint64_t* max_sequence = nullptr,
            uint64_t* blocks_checked = nullptr,
            uint64_t* first_error_offset = nullptr);

        // 恢复期下界/上界校验。只读取首、末两个数据块以及 MetaBlock；
        // 更宽的 MANIFEST 范围因兼容性仍视为有效，但若该范围排除了
        // 真实的数据键/meta 键，则会被拒绝，否则 Version 的候选选择
        // 可能把它们隐藏起来。
        // B16：这些已经读取的块/meta 还会给出一个*采样*的最大记录序号
        // （零额外 I/O）。当 manifest_last_sequence /
        // file_last_sequence 非零时，采样到的记录若高于任一边界
        // 即判为 Corruption。0 表示“未知/跳过”（没有 tag6 的旧记录、
        // 空数据库）。这是采样守卫，并非全覆盖：
        // 逐块强制校验位于 ValidateFullIntegrity /
        // VerifyIntegrity(kLiveSst)。若在此扫描全部数据块，会让
        // 打开/提交的 I/O 翻倍，因此有意不做。
        Status ValidateKeyRange(const std::string& manifest_smallest_ikey,
            const std::string& manifest_largest_ikey,
            const std::string& manifest_meta_smallest_user = {},
            const std::string& manifest_meta_largest_user = {},
            uint64_t manifest_last_sequence = 0,
            uint64_t file_last_sequence = 0) const;

        // Meta block 快路径: true = SST 含 range tombstone 或 Merge operand。
        bool HasMeta() const noexcept { return meta_off_ != 0; }
        // 细分类型快路径。TableReader::Open/OpenBatch 已在发布前完成 meta 加载，
        // 因此以下只读访问不触发 I/O，也不会与首次加载并发。
        bool HasRangeTombstones() const noexcept {
            return meta_reader_ && !meta_reader_->RangeTombstones().empty();
        }
        bool HasMergeOperands() const noexcept {
            return meta_reader_ && !meta_reader_->MergeOperands().empty();
        }

        // Meta block 查询接口（Open/OpenBatch 已在发布前完成加载，此处只读）
        // 检查 key 是否被 seq <= snap_seq 的 range tombstone 覆盖
        uint64_t MetaIsCoveredByRangeTombstone(const Slice& key, uint64_t snap_seq);
        // 收集 user_key 的所有 min_seq < seq <= snap_seq 的 merge operand
        bool MetaCollectMergeOperands(const Slice& user_key, uint64_t snap_seq, uint64_t min_seq, std::vector<MergeOperand>* out);
        // 获取 meta block 中的所有 range tombstone（供 compaction 归并）
        const std::vector<RangeTombstone>* MetaRangeTombstones();
        // 获取 meta block 中的所有 merge operand（供 compaction 归并）
        const std::vector<MergeOperand>* MetaMergeOperands();

    private:
        // 读取并校验当前文件中的 MetaBlock；reader 引用 payload，二者须同寿命。
        Status ReadMetaBlockFromDisk(std::string* payload,
            std::unique_ptr<MetaBlockReader>* reader) const;
        // 全量完整性扫描必须重新读取磁盘上的索引块，并将每条解析出的索引项
        // 与 Open 时捕获的字节逐一比对；索引字节本身没有 CRC。
        // B15: error_offset（可选）失败时回填索引区起点偏移。
        Status ValidateIndexOnDisk(uint64_t* error_offset = nullptr) const;
        // 一次性读取并解析 Meta block（Open/OpenBatch 提前调用，查询路径兜底）
        void EnsureMetaLoaded();
        // 索引项：块首键 + 块位置（与 TableBuilder::IndexEntry 对应）。
        struct IndexEntry {
            std::string ikey;      // 块首内部键（FindIndexPos 按 user key 二分）
            BlockHandle handle;    // 块体 (偏移,大小)，不含 trailer
        };

        // 普通构造：不打开文件（由 Open 设置 file_）
        TableReader(std::string path, uint64_t file_number,
            std::shared_ptr<ShardedLRUCache> cache)
            : path_(std::move(path)), file_number_(file_number),
            cache_(std::move(cache)) {
        }

        // 批量构造：直接持有已打开的 file_（OpenBatch 用）
        TableReader(std::string path, uint64_t file_number,
            std::shared_ptr<ShardedLRUCache> cache,
            std::unique_ptr<RandomAccessFile> file)
            : path_(std::move(path)), file_(std::move(file)),
            file_number_(file_number), cache_(std::move(cache)) {
        }

        // 功能: 读尾部 52B Footer，校验魔数/区间/非数据块 CRC，加载 Bloom 与索引。
        // 返回: false=文件过小/读失败/格式损坏。仅 Open 路径（打开期）调用。
        bool ParseMeta();

        // ★ 从已读好的 buffer 初始化 bloom_ 和 index_，不进行 I/O
        //   payload_buf 是 [payload_start, payload_start + payload_len) 的字节，
        //   内部按 bloom_off / index_off 相对于 payload_start 的偏移拆分
        // 返回: false=子区间越界或索引项损坏。OpenBatch 阶段 3 之后调用。
        bool InitFromPayload(const std::string& payload_buf,
            uint64_t payload_start,
            uint64_t bloom_off, uint64_t bloom_size,
            uint64_t index_off, uint64_t index_size,
            uint32_t bloom_crc, uint32_t index_crc);
        // 校验单文件与批量 SST 打开路径共用的不变量：
        // 内部键分隔符有序，且数据块句柄无间隙、按顺序排列。
        bool ValidateIndexLayout() const;
        // B15: error_offset（可选）失败时回填 Footer 区起点偏移（file_size_-44；
        // 文件过小时为 0）。
        Status ValidateFooterOnDisk(uint64_t* error_offset = nullptr) const;

        // 功能: 在索引上按 user key 二分，返回可能包含目标的块下标
        //   （最后一个首键 <= user_key 的块；目标小于全部首键时返回 0）。
        // 原理: 索引项存块首键，目标只可能落在首键不大于它的最后一块。
        // 线程安全: const 只读，可并发。
        size_t FindIndexPos(const Slice& user_key) const;
        // 功能: 取一个数据块的 Block 句柄——先查缓存，未命中则读盘、校验
        //   压缩类型与 crc32c，再以 eager=true Insert（同锁构造并返回句柄，
        //   5.4：省二次哈希/加锁）；缓存拒收（超容量）时自行构造兜底。
        // 参数: handle 块位置；block 出参。返回: OK / IOError / Corruption。
        // 线程安全: const，可并发；缓存与计数各自线程安全。
        Status ReadBlock(const BlockHandle& handle,
            std::shared_ptr<Block>* block, bool bypass_cache = false) const;

        // 以下成员打开完成后不可变（除 telemetry_ 发布前设置），读者无锁并发访问。
        std::string                       path_;        // 文件路径
        std::unique_ptr<RandomAccessFile> file_;        // 随机读句柄（平台层保证并发读安全）
        uint64_t                          file_number_ = 0;  // 文件号（缓存键成分）
        uint64_t                          file_size_ = 0;    // 文件字节数（越界校验上界）
        uint64_t                          index_off_ = 0;     // Footer 中的索引区起点
        uint64_t                          index_size_ = 0;    // Footer 中的索引区长度
        uint32_t                          bloom_crc_ = 0;     // Q2: footer 中的 bloom 区 CRC32C（0=空区跳过）
        uint32_t                          index_crc_ = 0;     // Q2: footer 中的 index 区 CRC32C（0=空区跳过）
        std::shared_ptr<ShardedLRUCache>  cache_;       // 共享块缓存（可为空=不缓存）

        // C4 独立预取缓冲：块偏移 → 已校验块体（不含 trailer）。仅启用
        // private_prefetch_ 时填充；迭代器 LoadBlock 命中即取走（move+erase）。
        // mutable + 自带锁：预取（const）与迭代器消费可并发，不污染共享 cache。
        mutable std::mutex prefetch_mu_;
        mutable std::unordered_map<uint64_t, std::string> prefetch_buf_;
        mutable std::atomic<bool> private_prefetch_{ false };

        BloomFilter             bloom_;         // 本表过滤器（不可变，可并发查询）
        std::vector<IndexEntry> index_;         // 块索引（按块首键升序）
        uint64_t                bloom_off_ = 0;   // Bloom 块文件偏移（字节）
        uint64_t                bloom_size_ = 0;  // Bloom 块字节数（0=无过滤器）
        uint64_t                data_end_ = 0;    // 数据区末尾偏移（=bloom_off，块越界校验用）
        uint64_t                num_entries_ = 0; // 索引项数（=数据块个数，见 NumEntries 注释）
        FilterTelemetry*        telemetry_ = nullptr;  // 遥测（裸指针，外部持有生命周期）

        // Meta block: range tombstone + merge operand（独立于 data block）
        uint32_t                meta_off_ = 0;    // Meta block 偏移（0=无，旧文件兼容）
        uint32_t                meta_size_ = 0;   // Meta block 载荷字节数（不含 trailer）
        bool                    meta_crc_present_ = false; // false=旧版无 trailer
        std::once_flag          meta_load_once_;  // 并发首次加载只执行一次
        Status                  meta_status_;     // 损坏/I/O 不得伪装成无 meta
        std::string             meta_buf_;        // Meta block 原始载荷
        std::unique_ptr<MetaBlockReader> meta_reader_;  // 解析后的 meta block（Open/OpenBatch 发布前已加载）
    };

} // namespace lsm
