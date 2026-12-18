// ============================================================================
// 文件: include/lsm/version_set.h
// 模块: 版本（Version）与版本集合（VersionSet / MANIFEST）
// 职责: Version 描述某一时刻各层 SST 的元数据布局；VersionSet 通过 MANIFEST
//   日志持久化版本变更（VersionEdit），重启时回放恢复，并管理文件号分配。
//
// 设计要点:
//   - Version 发布后不可变：写侧拷贝出新 Version 应用 edit 后整体替换 current_，
//     读者持 shared_ptr 无锁共享（配合 SuperVersion）。
//   - level_disjoint 按真实 key 区间维护（与本次进程的 compaction_style 配置
//     无关），决定点查走二分还是按文件号新→旧线性扫，防止静默丢数据。
//   - Overlapping 返回 const FileMeta*（4.4 指针化避免拷贝字符串与 shared_ptr）；
//     OrderByNumberDesc 降序索引缓存（5.2）在 RefreshLevelLayout 中同步重建。
//   - MANIFEST 只追加，记录数/字节数达阈值后重写全量快照并原子切换 CURRENT；
//     提交顺序不可乱：先 Append+Sync 日志成功，再更新内存 current_。
//   - 文件号批量预留（一次 MANIFEST 追加换多个号），降低元数据写频率。
// 性能相关: 读路径完全不碰 mu_（Current() 取指针后无锁）；写路径每次提交的
//   元数据 I/O 通过预留与截断摊薄。
// 注意事项: MANIFEST 记录编码与 VersionEdit 标签是磁盘格式，禁止改动（有逐字节
//   回归守护）。MANIFEST 写失败后 commit 状态不确定，必须重开库，禁止继续提交。
// ============================================================================
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <map>
#include <mutex>
#include <string>
#include <vector>
#include <utility>
#include "lsm/block_cache.h"
#include "lsm/env.h"
#include "lsm/options.h"
#include "lsm/sstable.h"
#include "lsm/status.h"
#include "lsm/version_edit.h"

namespace lsm {

    struct FilterTelemetry;

    // 某一时刻的全库 SST 布局快照。构建期（LogAndApply 内）单线程修改，
    // 发布（current_ 替换）后不可变，读者持 shared_ptr 无锁并发访问。
    class Version {
    public:
        // 一张 SST 的元数据（存于 MANIFEST，重启回放据此恢复）。
        struct FileMeta {
            uint64_t number;             // 文件号（全库唯一，越大越新）
            std::string smallest_ikey;   // 文件内最小内部键（含 8 字节 tag）
            std::string largest_ikey;    // 文件内最大内部键
            uint64_t file_size;          // 文件字节数（层容量统计用）
            std::shared_ptr<TableReader> reader;  // 已打开的读取器（共享所有权）
            // C3：文件内最大序列号（MANIFEST tag6；0=旧格式未记录）。
            // L0「最老 N 个」选取按它排数据年龄；读路径不依赖。
            uint64_t last_sequence = 0;
            // Meta block 快路径: true = SST 含 range tombstone 或 merge operand。
            // 读路径据此跳过无 meta 的 SST，避免无效 EnsureMetaLoaded 调用。
            bool has_meta = false;
            // Q5 数据/元数据范围分离：meta 区 user-key 覆盖范围（空=无独立 meta
            // 范围）。smallest_ikey/largest_ikey 是数据范围；Overlapping 用
            // 「数据 ∪ meta」并集选文件，层 disjoint 与读路径二分只用数据范围。
            std::string meta_smallest_user;
            std::string meta_largest_user;
        };
        // 各层文件列表：L0 按文件号降序（新→旧），Ln 按 smallest_ikey 升序。
        // 发布后不可变；构建期仅 LogAndApply 持 mu_ 的单线程修改。
        std::vector<std::vector<FileMeta>> levels;

        // ★ 每层的"实际"布局标志，与 levels 一一对应。
        // true  = 该层文件 user key 区间两两不相交，点查可以二分定位；
        // false = 存在重叠，点查必须按文件号从新到旧线性扫。
        //
        // 为什么不能沿用 Options::compaction_style 判断：
        //   磁盘上的布局是历史写入策略的结果，而 compaction_style 是本次打开
        //   进程的配置。同一个库先以 size-tiered 写入、再以 leveled 打开时，
        //   年轻层仍然重叠，按配置走二分会漏读 → 静默丢数据。
        // 标志由 AddFile / RemoveFile（及批量登记路径）依据真实区间维护，配置无关。
        std::vector<bool> level_disjoint;

        // 功能: 该层是否两两不相交（true=点查可二分）。越界层号保守返回 false。
        // 发布后只读，可并发。
        bool IsLevelDisjoint(int level) const noexcept {
            if (level < 0 || level >= static_cast<int>(level_disjoint.size()))
                return false;
            return level_disjoint[level];
        }

        // 功能: 向指定层登记一张新 SST（必要时扩容 levels），重排该层顺序
        //   （L0 按文件号降序 / Ln 按 smallest 升序）并 RefreshLevelLayout。
        // 参数: f 来自 VersionEdit 的元数据；reader 已打开的读取器（move 持有）。
        // 线程安全: 仅构建期由持 VersionSet::mu_ 的提交线程调用。
        void AddFile(int level, const VersionEdit::FileMeta& f,
            std::shared_ptr<TableReader> reader);
        // 功能: 从指定层移除文件号匹配的 SST 并 RefreshLevelLayout；level >= levels.size() 为无操作，level < 0 抛。
        // 线程安全: 仅构建期由持 mu_ 的提交线程调用。
        void RemoveFile(int level, uint64_t number);

        // --- 批量登记（大提交/恢复专用：避免逐文件排序刷新叠加成 O(n²)）---
        // 功能: 只把新 SST 追加进指定层容器（必要时扩容 levels），不排序、不刷新
        //   布局缓存。一批登记完成后必须对每个受影响层调用 SortAndRefreshLayout，
        //   否则该层顺序/disjoint 标志/降序索引处于中间态，禁止发布或读取。
        // 线程安全: 仅构建期由持 mu_ 的提交线程调用。
        void AddFileDeferred(int level, const VersionEdit::FileMeta& f,
            std::shared_ptr<TableReader> reader);
        // 功能: 只从指定层容器移除文件号匹配的 SST，不刷新布局缓存；
        //   level >= levels.size() 为无操作，level < 0 抛。与 AddFileDeferred
        //   配套，批末统一 SortAndRefreshLayout。
        // 线程安全: 仅构建期由持 mu_ 的提交线程调用。
        void RemoveFileDeferred(int level, uint64_t number);
        // 功能: 对指定层做一次排序（L0 按文件号降序 / Ln 按 smallest 升序）+
        //   RefreshLevelLayout。批量登记收尾时逐受影响层调用一次；最终状态与
        //   逐文件 AddFile/RemoveFile 完全一致（文件号/内部键全库唯一，无平局歧义）。
        // 线程安全: 仅构建期由持 mu_ 的提交线程调用。
        void SortAndRefreshLayout(int level);
        // 功能: 找出指定层与 [smallest, largest] user key 区间相交的全部文件。
        // 参数: smallest/largest 为内部键（内部取 UserKeyOf 后按 user key 比较，
        //   直接比 Slice，无 ToString 拷贝）。返回: 相交文件指针列表（可能为空）。
        // 4.4：返回指向本 Version 内 FileMeta 的指针，避免按值拷贝
        // 字符串键与 shared_ptr<TableReader>。Version 发布后不可变，
        // 指针在 Version 生命周期内稳定；调用方不得在 Version 释放后使用。
        // 线程安全: const 只读，可并发（compaction 选文件与读路径共用）。
        std::vector<const FileMeta*> Overlapping(int level,
            const std::string& smallest,
            const std::string& largest) const;

        // 重新计算某一层的布局标志。非 0 层按 smallest 升序有序，O(n) 相邻判定；
        // L0 按文件号排序，先按键排序再判定（L0 文件数很小）。
        // 同时（5.2）同步重建该层 by-number 降序索引缓存 order_by_number_。
        // 判定依据真实区间：a.largest_user >= b.smallest_user 即相交。
        // 线程安全: 写侧操作，仅 AddFile/RemoveFile/SortAndRefreshLayout（持 mu_）调用。
        void RefreshLevelLayout(int level);

        // 5.2：返回某层文件按文件号降序（新→旧）的索引，供重叠层点查顺序遍历。
        // 索引在 RefreshLevelLayout（写侧，AddFile/RemoveFile 调用）中同步重建，
        // 发布后 Version 不可变，读者无锁共享。避免每次 Get 都 vector+sort。
        // 索引指向 levels[level] 的下标；level 非法或该层为空时返回空向量。
        const std::vector<uint32_t>& OrderByNumberDesc(int level) const;

    private:
        // 每层 by-number 降序索引缓存，与 levels 一一对应，随布局刷新重建。
        // 元素为 levels[level] 的下标；写侧（持 mu_）重建，发布后读者无锁只读。
        std::vector<std::vector<uint32_t>> order_by_number_;
    };

    // 全库元数据管理者：MANIFEST 持久化 + 版本发布 + 文件号分配。
    // 线程安全: 公开方法内部持 mu_（除无锁快路径），可多线程并发调用；
    //   启动期钩子 SetFilterTelemetry 不取锁。
    class VersionSet {
    public:
        struct WalSegmentState {
            bool has_durable_boundary = false;
            uint64_t durable_size = 0;
            uint64_t last_sequence = 0;
        };
        struct WalGenerationState {
            uint32_t highest_segment = 0;
            bool obsolete = false;
            std::map<uint32_t, WalSegmentState> durable_segments;
        };
        using WalGenerationMap = std::map<uint64_t, WalGenerationState>;
        // 一次 mu_ 临界区内复制出的恢复锚点。供只读完整性检查使用，避免
        // manifest 号、字节长度和 WAL 代际表被拆成互不一致的多次读取。
        struct RecoveryAnchor {
            uint64_t manifest_number = 0;
            uint64_t manifest_bytes = 0;
            uint64_t last_sequence = 0;
            uint64_t log_number = 0;
            bool wal_tracking_enabled = false;
            uint64_t wal_legacy_max_generation = 0;
            WalGenerationMap wal_generations;
        };
        // 功能: 建空 VersionSet（levels 按 max_levels 预置、各层标记 disjoint）。
        // 参数: db_path 库目录；cache 全库共享的 block cache（传给各 TableReader）。
        // 注意: 构造后需调用 Recover 才有真实状态。
        VersionSet(std::string db_path, const Options& opt,
            std::shared_ptr<ShardedLRUCache> cache);
        ~VersionSet();

        VersionSet(const VersionSet&) = delete;
        VersionSet& operator=(const VersionSet&) = delete;

        // 功能: 启动恢复——读 CURRENT 定位 MANIFEST，逐条回放 VersionEdit
        //   （AddFile/DeleteFile 折叠成最终文件集合），OpenBatch 并行打开 SST，
        //   清理未被引用的孤儿 SST；无 CURRENT、无 SST/MANIFEST、且无非空规范
        //   WAL 时初始化空库快照。非空规范 WAL 且未显式迁移时不写快照并返回
        //   Corruption（只读则零写入返回 OK，由调用方在内存中重放）。
        // 原理: 回放在 map 上折叠最终状态，被 compaction 删除的文件不会再打开；
        //   MANIFEST 引用的 SST 缺失视为损坏（返回 Corruption）。
        // B.5: opt.manifest_recovery_mode 控制尾部半写处理——kStrict（默认）任何
        //   截断都拒开；kTruncateTail 先备份 MANIFEST-<n>.corrupt-bak 再截断到最后
        //   完整记录继续恢复（备份失败拒绝修复）；中部损坏两模式都报错。
        // B.6: read_only=true 时零文件改动——无 CURRENT 且没有非空规范 WAL 时
        //   直接拒开（不初始化空库快照）；已有非空规范 WAL 则不写盘返回 OK。
        //   尾部半写一律拒开（kTruncateTail 退化为 kStrict，只读永不修复）、
        //   不重开 MANIFEST 追加句柄、不做孤儿 SST 清理。
        // 返回: OK 或 Corruption/IOError。线程安全: 内部持 mu_；应在启动期调用。
        Status Recover(bool read_only = false);

        // 加锁包装：外部调用者使用
        // 功能: 原子提交一次版本变更——先在私有副本上完整构建候选 Version
        //   （删/增文件、排序与布局刷新均在持久化前完成），再把 edit 追加进
        //   MANIFEST 并 Sync；成功后以无分配的指针/标量更新发布候选版本，最后
        //   视阈值截断 MANIFEST。日志失败则 current_ 与元数据状态不变。
        // 参数: readers 与 edit->AddedFiles() 一一对应（数量不符报错）。
        // 返回: OK / IOError（含 commit 状态不确定）/ 其它 I/O 错误。
        // 线程安全: 内部持 mu_；flush 与 compaction 的提交在此串行化。
        Status LogAndApply(VersionEdit* edit,
            const std::vector<std::shared_ptr<TableReader>>& readers);

        // 确定性测试钩子：在构建候选 Version 之前失败，
        // 即在追加任何 MANIFEST 字节之前。
        static void FailNextCandidatePreparationForTesting() noexcept {
            fail_next_candidate_preparation_for_testing_.store(true,
                std::memory_order_release);
        }
        static bool CandidatePreparationFailurePendingForTesting() noexcept {
            return fail_next_candidate_preparation_for_testing_.load(
                std::memory_order_acquire);
        }
        static void DisableCandidatePreparationFailureForTesting() noexcept {
            fail_next_candidate_preparation_for_testing_.store(false,
                std::memory_order_release);
        }

        // 功能: 取当前版本快照（shared_ptr 共享所有权）。
        // 原理: 仅在取指针瞬间持 mu_；返回后 Version 不可变，读者全程无锁。
        std::shared_ptr<const Version> Current() const;

        uint64_t LastSequence() const;   // 已提交的最大序列号（持 mu_ 读）
        uint64_t LogNumber() const;      // 当前 WAL 文件号（持 mu_ 读）
        bool WalTrackingEnabled() const;
        uint64_t WalLegacyMaxGeneration() const;
        WalGenerationMap WalGenerations() const;
        RecoveryAnchor GetRecoveryAnchor() const;

        // 功能: 分配下一个全局唯一文件号（写入 *number）。
        // 原理: 批量预留——号池耗尽时一次 MANIFEST 追加预留
        //   file_number_reservation_size 个连续号，摊薄元数据写。
        // 返回: OK / IOError（commit 不确定）/ Corruption（号空间耗尽）。
        // 线程安全: 内部持 mu_；flush 与 compaction 可并发取号。
        Status NewFileNumber(uint64_t* number);
        // 功能: 查询 MANIFEST 提交状态是否不确定（加锁版）。
        // 一旦为 true 表示日志可能写了一半，必须重开库，禁止继续提交。
        bool CommitStateUncertain() const;
        // ★ 无锁读：commit 状态是单向标志（false→true，永不回退），
        // 用原子镜像即可安全判定，写路径每次 Put 都要读它，不该抢 mu_。
        bool CommitStateUncertainFast() const noexcept {
            return commit_state_uncertain_atomic_.load(std::memory_order_acquire);
        }
        // ★ B.4 功能: 把当前元数据一致性快照复制进检查点目录——MANIFEST 整
        //   文件字节复制（保持同名）+ CURRENT（tmp→Sync→Rename→SyncDir 原子
        //   写入），并输出当前版本全部存活 SST 文件号与 WAL 代际号。
        // 原理: 全程持 mu_，与 LogAndApply 的追加/截断切换串行——绝不会拷到
        //   半写记录或正被回收的旧 MANIFEST。调用方（DB::CreateCheckpoint）
        //   须另持 compaction_mu_/flush_mu_ 保证存活 SST 在链接期间不被删除。
        // 参数: dir 已创建且为空的检查点目录；出参为 live SST、log number、
        //       tracking 标志及同一 MANIFEST 快照中的非 obsolete generation/high-water。
        // 返回: OK / IOError / InvalidArgument（出参为空）。
        // 线程安全: 内部持 mu_，可并发。
        Status SnapshotForCheckpoint(const std::string& dir,
            std::vector<uint64_t>* live_files, uint64_t* log_number,
            bool* wal_tracking_enabled,
            std::vector<std::pair<uint64_t, uint32_t>>* wal_segments);

        // 功能: 设置过滤器遥测指针（此后新登记的 TableReader 都会挂上它）。
        // 注意: 裸指针，调用方保证 telemetry 生命周期覆盖本对象；应在启动期设置。
        void SetFilterTelemetry(FilterTelemetry* telemetry) noexcept {
            filter_telemetry_ = telemetry;
        }

    private:
        // ★ 无锁实现：调用者必须已持有 mu_
        // 提交流程见 LogAndApply；commit 状态不确定时直接拒绝（防半写日志上再追加）。
        Status LogAndApplyLocked(
            VersionEdit* edit,
            const std::vector<std::shared_ptr<TableReader>>& readers);

        // 把 current_ 的全量状态写成一份新 MANIFEST，原子切换 CURRENT，
        // 再删除旧 MANIFEST。空库初始化与运行期截断共用这条路径。
        // 注意: 快照必须含全部 AddFile（只写元数据会抹掉所有 SST）；
        //   旧 MANIFEST 删除失败不影响正确性（下次 Recover 会清理孤儿 SST 与
        //   未被 CURRENT 指向的编号 MANIFEST；.corrupt-bak 因非纯数字名保留），
        //   仅记日志。调用者已持有 mu_。
        Status WriteSnapshotLocked();
        // 功能: 写 CURRENT.tmp（内容 MANIFEST-号）→ Sync → 原子 Rename 为 CURRENT
        //   → SyncDir，保证崩溃后 CURRENT 要么旧要么新。调用者已持有 mu_。
        Status SetCurrentFileLocked(uint64_t manifest_number);
        // 功能: 编码一条 edit 追加进 MANIFEST 并 Sync，成功后累计记录数/字节数。
        // 注意: Append 或 Sync 失败即置 commit_state_uncertain_（含原子镜像），
        //   此后拒绝一切提交。调用者已持有 mu_。
        Status AppendEditLocked(const VersionEdit& edit);
        // 追加记录数 / 字节数达到阈值时截断 MANIFEST。调用者已持有 mu_，
        // 且必须在 current_ 更新之后调用，否则快照会丢掉刚提交的 edit。
        Status MaybeCompactManifestLocked();

        std::string db_path_;                       // 库目录（构造后不变）
        Options opt_;                               // 配置副本（构造后不变）
        std::shared_ptr<ShardedLRUCache> cache_;    // 全库共享 block cache（构造后不变）

        mutable std::mutex mu_;          // 保护以下全部可变状态（const 读也要持锁；filter_telemetry_ 除外）
        std::shared_ptr<Version> current_;  // 当前版本；替换即发布，旧版本靠引用存活
        uint64_t last_sequence_ = 0;     // 已提交最大序列号（条数语义，单调递增）
        uint64_t log_number_ = 0;        // 当前 WAL 文件号
        bool wal_tracking_enabled_ = false;  // MANIFEST 已启用 WAL 生命周期/边界跟踪
        uint64_t wal_legacy_max_generation_ = 0;  // 显式声明仍属 legacy/untracked 的最大 WAL 编号
        WalGenerationMap wal_generations_;   // 含 obsolete 标记；快照仅保留仍需 replay 的代际
        uint64_t next_file_number_ = 1;  // 下一个待分配文件号（单调递增）
        uint64_t reserved_file_number_end_ = 1;  // 已持久化预留的号池上界（不含）
        uint64_t manifest_number_ = 1;   // 当前 MANIFEST 的文件号
        bool commit_state_uncertain_ = false;  // 日志半写标志；置 true 后永不回退
        // commit_state_uncertain_ 的原子镜像。所有写入点都在 mu_ 内同步更新。
        // release 写 / acquire 读：写路径每次 Put 用 Fast 版无锁判定。
        std::atomic<bool> commit_state_uncertain_atomic_{ false };
        std::unique_ptr<WritableFile> manifest_file_;  // 追加中的 MANIFEST 句柄
        // 当前 MANIFEST 已 Sync 的文件字节数，以及其中的记录条数，用于触发截断。
        // EncodeManifestRecord 的输出已经包含 u32 长度头和 u32 CRC，
        // manifest_bytes_ 必须等于这段已提交字节，不能再把 8 字节头加一次。
        uint64_t manifest_records_ = 0;
        uint64_t manifest_bytes_ = 0;
        FilterTelemetry* filter_telemetry_ = nullptr;  // 遥测（裸指针，外部持有生命周期）
        inline static std::atomic<bool> fail_next_candidate_preparation_for_testing_{ false };
    };

} // namespace lsm