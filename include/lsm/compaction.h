// ============================================================================
// 文件: include/lsm/compaction.h
// 模块: Compaction 策略与执行（选文件 / k 路归并 / 流水线 I/O）
// 职责: CompactionPolicy 决定「哪些文件、从哪层到哪层」归并；CompactionIO
//   执行归并产出新 SST（VersionEdit::FileMeta），交由 VersionSet 原子提交。
//
// 设计要点:
//   - Leveled: L0 触发后取全部 L0 + L1 重叠文件；Ln 按容量超目标选种子文件，
//     ExpandToCleanCut 扩到干净切割（unordered_set 判重 + max_rounds 上界防死循环）。
//   - Tiered: 同层允许重叠，达到 fanout 后整层归并晋升，不拉下一层文件（写放大低）。
//   - Hybrid: 写密集时年轻层走 tiered，深层/读密集走 leveled 恢复无重叠布局。
//   - 归并: 默认 min-heap 选最小 key（compaction_heap_merge=true，4.1），
//     每步 O(log k)；置 false 回退线性扫描 O(k) 作 A/B。同 user_key 恒保留
//     最新版；B.3 起旧版本若被活跃快照（Input.active_snapshots）覆盖也保留。
//     墓碑在非最底层保留；串行归并最底层默认丢弃，但快照需要或必须阻断更早
//     Merge Operand 时保留。CP-D4: merge operand 按 user key 分摊到对应输出
//     文件/段（读路径跨文件按全局 seq 聚合，物理分布不影响读结果）；range
//     tombstone 跨度不可拆分，仍整体写入首个输出文件/首段。Subcompaction 按每
//     key 最小 operand sequence 精确保留需要的 Delete 屏障；无旧 operand 依赖的墓碑仍回收。
//     输出按 max_file_size 在 user key 边界切分。
//   - Pipelined: 先用 AsyncIOBackend 预取输入数据块再归并，失败降级同步读。
// 性能相关: compaction 决定写放大与空间放大；预取把随机读转批量顺序读。
// 注意事项: L0 文件互相重叠，必须全部一起归并，否则破坏新→旧覆盖语义。
//   文件号通过 allocate_file_number 现取，避免长期占住 VersionSet 锁。
//   策略/执行对象无内部可变状态，Run 由 compaction 线程调用（默认单线程）。
// ============================================================================
#pragma once
#include <atomic>
#include <functional>
#include <memory>
#include <string>
#include <vector>
#include "lsm/metrics.h"
#include "lsm/options.h"
#include "lsm/sstable.h"
#include "lsm/version_set.h"

namespace lsm {

    class MergeOperator;

    // 策略接口：只做决策（选文件），不做 I/O。实现无可变状态，可并发调用。
    class CompactionPolicy {
    public:
        virtual ~CompactionPolicy() = default;

        // 一次归并任务的完整输入描述。
        struct Input {
            int from_level = 0;                    // 源层号
            int to_level = 1;                      // 目标层号（tiered 最底层时可等于源层）
            std::vector<uint64_t> input_file_numbers;  // 参与归并的全部文件号（含跨层重叠文件）
            std::string smallest_ikey;             // 输入覆盖的最小内部键
            std::string largest_ikey;              // 输入覆盖的最大内部键
            bool is_bottommost = false;   // 是否是最底层（决定墓碑能否丢弃）
            // C3 trivial move：单文件 Ln→Ln+1 且目标层无区间重叠时，
            // 只改元数据层归属（不读不写数据块）。由策略判定、DoCompaction 执行。
            bool trivial_move = false;
            // B.3: 活跃读快照序列号（升序，由 DB 在 Run 前从注册表导出）。
            // 归并对每个快照保留其可见的最新版本（含墓碑）；空列表 = 无快照，
            // 丢弃判定退化为原逻辑（只留最新版），输出逐字节一致（有守护）。
            std::vector<uint64_t> active_snapshots;
        };

        // 功能: 依据当前版本与配置挑选归并任务；返回空表示无需 compaction。
        // 参数: version 已发布的不可变版本（只读）；max_tasks 任务数上限
        //   （C.1，默认 1=既有单任务行为；>1 时返回文件集互不相交的多任务）。
        // 返回: 任务列表（≤ max_tasks 个）。
        // 线程安全: const 决策，可并发；由后台调度线程调用。
        virtual std::vector<Input> PickCompaction(const Version& version,
            const Options& opt, int max_tasks = 1) = 0;
        virtual std::string Name() const = 0;   // 策略名（日志/诊断用）

        // ---- DownForce 决策观测（纯计数，不参与调度）----
        // 背景: C.1 多任务要求文件集互不相交；相邻层任务天然共享文件
        //（Ln 种子 + Ln+1 重叠），被 intersects 拦截即丧失跨层并行机会。
        // 拦截率高 → 跨层流水线（DownForce 方向）有收益空间；低 → 不做。
        // 线程安全: relaxed 原子，可并发累加/读取。
        // 候选任务计数（仅 max_tasks>1 的 Ln 扫描段，每个超容量层一次）。
        virtual uint64_t ConflictCandidates() const { return 0; }
        // 因与已选任务文件集相交而被拦截的候选数。
        virtual uint64_t ConflictBlocked() const { return 0; }
    };

    // Leveled 策略：L0 文件数达 level0_trigger 优先归并；否则自 L1 起找
    // 容量超过 TargetLevelSize 的层，选最老文件为种子向下一层归并。
    class LeveledPolicy : public CompactionPolicy {
    public:
        // 功能: 挑选 leveled 归并任务（L0 优先，其次超容量层）。max_tasks>1
        //   时继续扫描更深层，收集文件集互不相交的多任务（C.1 并行归并）。
        // 线程安全: const 决策，可并发。
        std::vector<Input> PickCompaction(const Version& version,
            const Options& opt, int max_tasks = 1) override;
        std::string Name() const override { return "leveled"; }
        uint64_t ConflictCandidates() const override {
            return conflict_candidates_.load(std::memory_order_relaxed);
        }
        uint64_t ConflictBlocked() const override {
            return conflict_blocked_.load(std::memory_order_relaxed);
        }

        friend class HybridPolicy;   // Hybrid 复用 BuildL0/BuildLevel 决策

    private:
        // 功能: 构建 L0→L1 任务：L0 文件互相重叠，必须全部纳入，
        //   再加上 L1 重叠文件并 ExpandToCleanCut；据更下层重叠判定 is_bottommost。
        Input BuildL0Compaction(const Version& v);
        // 功能: C3「最老 N 个」L0→L1 选取：按每文件末序号取最老 N 个连续段，
        //   仅当留下文件的数据整体更新（末序号严格大于选中段最大值）才成立；
        //   任一文件缺末序号或年龄序不满足 → 返回空输入，调用方回退全量。
        Input BuildL0OldestNCompaction(const Version& v, int n);
        // 功能: L0 文件数已经远高于触发线时，只把最新的一批 L0 文件合成一个
        //   仍留在 L0 的新文件。新文件号更大，读序仍是新→旧，不会把旧值抬到
        //   更新的文件前面。不能改成合并最老的几个：输出文件号会变成最新。
        Input BuildIntraL0Compaction(const Version& v, int batch);
        // 功能: 构建 Ln→Ln+1 任务：取该层文件号最小（最老）者为种子，
        //   本层与下层都扩到干净切割。
        Input BuildLevelCompaction(const Version& v, int level);
        // 功能: 把与当前 [smallest,largest] 区间重叠的同层文件不断并入输入，
        //   直到区间不再增长（干净切割：输出不会与未选文件键区间纠缠）。
        // 原理: 4.3 unordered_set O(1) 判重；每轮至少新增一个文件才继续，
        //   max_rounds = 层文件数+1 上界，杜绝异常下死循环。
        // 参数: smallest/largest/files 既是输入也是输出（就地扩展）。
        void ExpandToCleanCut(const Version& v, int level,
            std::string* smallest, std::string* largest,
            std::vector<uint64_t>* files);
        // 功能: 层目标容量（字节）= base * multiplier^(level-1)（L1 即 base）。
        static size_t TargetLevelSize(int level, const Options& opt);
        // 功能: 求一组文件的总字节数。纯函数，可并发。
        static size_t TotalSize(const std::vector<Version::FileMeta>& files);

        // DownForce 决策观测计数（见基类说明；mutable 因 PickCompaction const）。
        mutable std::atomic<uint64_t> conflict_candidates_{ 0 };
        mutable std::atomic<uint64_t> conflict_blocked_{ 0 };
    };

    // 同层文件允许 key 重叠。达到 fanout 后把该层全部文件归并后晋升到下一层，
    // 不把下一层已有文件拉进输入（这是 size-tiered 降低写放大的原因）。
    class TieredPolicy : public CompactionPolicy {
    public:
        // 功能: 自 L0 起找首个文件数达到触发值的层（L0 触发值取
        //   min(tiered_fanout, level0_trigger) 且 ≥2，其余层为 fanout）。
        //   最底层晋升目标为自身（原地归并）。线程安全: const 决策，可并发。
        std::vector<Input> PickCompaction(const Version& version,
            const Options& opt, int max_tasks = 1) override;
        std::string Name() const override { return "size-tiered"; }
    };

    // 写密集：年轻层（< hybrid_leveled_from）走 tiered。
    // 读密集或深层：走 leveled，把重叠文件一并归并，恢复无重叠布局。
    class HybridPolicy : public CompactionPolicy {
    public:
        // 功能: 按观测读写比（observed_write_read_ratio ≥ hybrid_write_heavy_ratio
        //   视为写密集）逐层分派 tiered / leveled 决策；最底层也可触发 tiered 原地归并。
        // 线程安全: const 决策，可并发。
        std::vector<Input> PickCompaction(const Version& version,
            const Options& opt, int max_tasks = 1) override;
        std::string Name() const override { return "hybrid"; }
        uint64_t ConflictCandidates() const override {
            return conflict_candidates_.load(std::memory_order_relaxed);
        }
        uint64_t ConflictBlocked() const override {
            return conflict_blocked_.load(std::memory_order_relaxed);
        }

    private:
        // DownForce 决策观测计数（与 LeveledPolicy 同口径）。
        mutable std::atomic<uint64_t> conflict_candidates_{ 0 };
        mutable std::atomic<uint64_t> conflict_blocked_{ 0 };
    };

    // Compaction 阶段测量接收器。指针指向 DB::AtomicStats 中的长生命周期原子计数器；
    // Sink 本身只在 DB 构造完成后设置一次，后台并行任务并发写入这些 atomic。
    // enabled=false 时 RAII 计时器不读取时钟；自定义 CompactionIO 可忽略该扩展。
    struct CompactionPhaseMetrics {
        AtomicDurationCounter* input_read = nullptr;       // 输入 Iterator/Prefetch 读取等待
        AtomicDurationCounter* merge_pipeline = nullptr;   // 执行器归并主段（inclusive）
        AtomicDurationCounter* output_open = nullptr;      // 创建/打开输出 TableBuilder 文件
        AtomicDurationCounter* output_build = nullptr;     // 输出 SST 逐条 Add（高频采样）
        AtomicDurationCounter* output_sync = nullptr;      // 输出 SST 设备 Sync/Close
        bool enabled = false;
        // 每个输出 SST 的 FinishUnsynced 内容收尾；该阶段全量计时。
        // 放在末尾，保持旧版 CompactionPhaseMetrics 聚合初始化顺序。
        AtomicDurationCounter* output_finish = nullptr;
    };

    // 功能: 按配置枚举创建策略（kSizeTiered/kHybrid/其余含未知值→kLeveled）。
    // 返回: 新分配策略对象。线程安全: 纯工厂，可并发。
    std::unique_ptr<CompactionPolicy> MakeCompactionPolicy(CompactionStyle style);

    // Run 通过 allocate_file_number 现取文件号，避免在归并期间长时间占住
    // 文件号锁，从而让 flush 与 compaction 真正并行。
    class CompactionIO {
    public:
        virtual ~CompactionIO() = default;
        // 功能: 执行一次 k 路归并，产出新 SST 并填充 outputs（元数据，待提交）。
        // 参数: input 策略选定的任务；readers 与 input 文件一一对应的读取器；
        //   output_dir 输出目录；allocate_file_number 文件号分配回调（内部短持
        //   VersionSet 锁）；outputs 出参，成功时为新增文件列表。
        // 返回: OK 或错误；失败时已产出的半成品文件会被清理，outputs 清空。
        // 线程安全: 由 compaction 线程调用（compaction_threads 默认 1）；
        //   回调与 block cache 自身线程安全。
        virtual Status Run(const CompactionPolicy::Input& input,
            const std::vector<std::shared_ptr<TableReader>>& readers,
            const std::string& output_dir,
            const std::function<Status(uint64_t*)>& allocate_file_number,
            const Options& opt,
            const MergeOperator* merge_op,
            std::vector<VersionEdit::FileMeta>* outputs) = 0;
        virtual std::string Name() const = 0;   // 执行器名（日志/诊断用）
        // C.2: 注入后台写限速器（可空=不限速）。默认忽略（自定义执行器可不实现）。
        virtual void SetRateLimiter(RateLimiter*) {}
        // 阶段测量由具体内置执行器可选接收；基类虚表不增加槽位。
    };

    // 同步执行器：逐条取最小 internal key 归并。
    // 原理: 默认 min-heap 选 best（compaction_heap_merge=true，4.1，每步
    //   O(log k)）；置 false 回退线性扫描。平局取下标更小者，弹出顺序与线性扫描逐条一致。
    //   同 user_key 恒保留最新版（4.2 Slice 判重，免 ToString）；B.3 起被活跃
    //   快照覆盖的旧版本也保留（游标自最大快照向小推进）；最底层墓碑默认
    //   丢弃，但被快照覆盖或需遮蔽更早快照旧值时保留；无快照退化为原规则。
    //   输出达 max_file_size 在 user key 边界切分。
    class SyncCompactionIO : public CompactionIO {
    public:
        // 语义见 CompactionIO::Run。线程安全: 由 compaction 线程调用。
        Status Run(const CompactionPolicy::Input& input,
            const std::vector<std::shared_ptr<TableReader>>& readers,
            const std::string& output_dir,
            const std::function<Status(uint64_t*)>& allocate_file_number,
            const Options& opt,
            const MergeOperator* merge_op,
            std::vector<VersionEdit::FileMeta>* outputs) override;
        std::string Name() const override { return "sync"; }
        // C.2: 注入后台写限速器（可空=不限速）；DB 打开时经基类指针设置一次。
        void SetRateLimiter(RateLimiter* limiter) override { rate_limiter_ = limiter; }
        void SetPhaseMetrics(const CompactionPhaseMetrics& metrics) {
            phase_metrics_ = metrics;
        }

    protected:
        RateLimiter* rate_limiter_ = nullptr;   // C.2 后台写限速（可空）
        CompactionPhaseMetrics phase_metrics_{};
        // subcompaction：L0→L1 全量下推按 key 均匀分 N 段、N 线程并行归并
        //（归并占 compaction 99%+ 耗时，分区并行是 L0→L1 唯一加速手段）。
        Status RunSubcompaction(const CompactionPolicy::Input& input,
            const std::vector<std::shared_ptr<TableReader>>& readers,
            const std::string& output_dir,
            const std::function<Status(uint64_t*)>& allocate_file_number,
            const Options& opt,
            const MergeOperator* merge_op,
            std::vector<VersionEdit::FileMeta>* outputs);
        // 单段归并：has_seg_start/end 显式区分无界与合法空 user key。
        Status MergeOneSegment(const CompactionPolicy::Input& input,
            const std::vector<std::shared_ptr<TableReader>>& readers,
            const std::string& output_dir,
            const std::function<Status(uint64_t*)>& allocate_file_number,
            const Options& opt,
            const MergeOperator* merge_op,
            bool has_seg_start, const std::string& seg_start,
            bool has_seg_end, const std::string& seg_end,
            std::vector<VersionEdit::FileMeta>* outputs);
    };

    // 先用 AsyncIOBackend 把输入 SST 的数据块预取进 block cache，再执行归并。
    // 预取失败时降级为同步读，不改变归并结果。
    class PipelinedCompactionIO : public CompactionIO {
    public:
        // 功能: 对每个输入 reader 调 PrefetchDataBlocks（批量异步读灌缓存，
        //   惰性 Insert 不构造 Block），随后完全复用 SyncCompactionIO::Run；
        //   归并读块时命中缓存，随机读转批量顺序读。
        // 注意: 后端不可用/预取失败仅记日志降级，不影响正确性。
        // 线程安全: 由 compaction 线程调用。
        Status Run(const CompactionPolicy::Input& input,
            const std::vector<std::shared_ptr<TableReader>>& readers,
            const std::string& output_dir,
            const std::function<Status(uint64_t*)>& allocate_file_number,
            const Options& opt,
            const MergeOperator* merge_op,
            std::vector<VersionEdit::FileMeta>* outputs) override;
        std::string Name() const override { return "pipelined-async"; }
        // C.2: 透传限速器给内部同步执行器。
        void SetRateLimiter(RateLimiter* limiter) override { sync_.SetRateLimiter(limiter); }
        void SetPhaseMetrics(const CompactionPhaseMetrics& metrics) {
            phase_metrics_ = metrics;
            sync_.SetPhaseMetrics(metrics);
        }

    private:
        CompactionPhaseMetrics phase_metrics_{};
        SyncCompactionIO sync_;   // 实际归并执行器（无状态，可安全复用）
    };

} // namespace lsm
