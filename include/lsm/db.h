// ============================================================================
// 文件: include/lsm/db.h
// 模块: LSM-Tree KV 引擎门面
// 职责: DB 类的对外接口（Put/Delete/Write/Get/Flush/Compact）与全部内部
//       状态声明；另定义统计快照结构 Stats / WritePathStats。
//
// 设计要点:
//   - 写路径：Put/Delete/Write 统一走 WriteInternal（P1-7）→ 背压 →
//     WAL 组提交（leader/follower）→ memtable Add → 阈值触发轮转。
//   - 读路径：Get 走 SuperVersion 无锁读视图（mem/imm/version 引用组合），
//     快照序列号 acquire 读（5.5），全程不拿写锁，是读吞吐核心。
//   - 背压三档：immutable ≥ stop 阻塞等 flush；immutable ≥ slowdown 且 L0
//     文件数达到 max(level0_trigger*2, 4) 才短睡（L0 健康时不因队列到 2
//     就每个 Put 睡 1ms）；compaction backlog 超限再短睡。P1-5 用原子镜像
//     走无锁快路径。
//   - 后台：flush 池 + compaction 池分离（scheduler_）；P1-4 并行构建 SST、
//     串行按序提交 VersionEdit（MANIFEST 顺序性不可乱）。
//   - P1-6 轮转：WAL 创建 + SyncDir 移出 write_mu_ 独占区，rotate_mu_
//     串行化轮转 I/O；指针替换段仍持独占锁。封存水位与新 WAL 的下一序号
//     必须在独占锁之后重读 seq_（异步窗口内写者还会继续发号）。
// 性能相关: 写吞吐取决于 WAL 批聚合与背压；读吞吐取决于 SuperVersion 与
//           block cache/bloom。锁体系见各成员注释。
// 注意事项: 成员声明顺序即构造顺序（block_cache_ 先于 versions_，
//           scheduler_ 先于 bg_），不可重排；同一 db_path 进程间/进程内
//           双重互斥，禁止双开。
// ============================================================================
#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include "lsm/block_cache.h"
#include "lsm/compaction.h"
#include "lsm/db_iterator.h"
#include "lsm/rate_limiter.h"
#include "lsm/memtable.h"
#include "lsm/options.h"
#include "lsm/filter_policy.h"
#include "lsm/metrics.h"
#include "lsm/merge_operator.h"
#include "lsm/scheduler.h"
#include "lsm/snapshot.h"
#include "lsm/sstable.h"
#include "lsm/status.h"
#include "lsm/version.h"
#include "lsm/version_set.h"
#include "lsm/wal.h"
#include "lsm/write_batch.h"
#include "lsm/write_options.h"

namespace lsm {

    // 写路径分段耗时快照（GetStats 填充）。纯值类型，无并发属性。
    // 计时字段仅在 collect_write_path_stats=true 时非零；单位见各行。
    // WAL 细分项 = 已轮转代际的累计 + 当前活跃 WAL 的实时值。
    struct WritePathStats {
        uint64_t capacity_wait_ns = 0;       // 背压等待累计（ns）：stop 阻塞 + slowdown 短睡
        uint64_t write_lock_wait_ns = 0;     // 获取 write_mu_ 共享锁的等待（ns）
        uint64_t wal_append_ns = 0;          // WAL Append/AppendBatch 全程（ns，含排队与 I/O）
        uint64_t memtable_lock_wait_ns = 0;  // 获取 memtable_mu_ 的等待（ns，仅非线程安全表路径）
        uint64_t memtable_add_ns = 0;        // memtable 逐条 Add 累计（ns）
        uint64_t rotation_ns = 0;            // 前台触发轮转的耗时（ns）
        uint64_t wal_mutex_wait_ns = 0;      // WAL 组提交锁等待（ns）
        uint64_t wal_queue_wait_ns = 0;      // 跟随者等票号发布的等待（ns）
        uint64_t wal_append_io_ns = 0;       // leader 实际写盘 I/O（ns）
        uint64_t wal_sync_ns = 0;            // WAL fsync 耗时（ns，全局 sync_wal 或按批 sync 触发才有值）
        uint64_t wal_batches = 0;            // WAL 批次数（批）；records/batches = 平均批聚合度
        uint64_t wal_records = 0;            // WAL 记录数（条）
        uint64_t background_flush_ns = 0;    // 后台 flush 耗时累计（ns）
        uint64_t background_flushes = 0;     // 后台 flush 轮次（次）
        uint64_t flush_mutex_wait_ns = 0;    // 获取 flush_mu_ 的等待累计（ns，C2；前台 Flush/后台工单）
        uint64_t immutable_publish_ns = 0;   // immutable 入队→发布进读视图的延迟累计（ns，C2；按表计）
        uint64_t compaction_lock_hold_ns = 0; // compaction_mu_ 持有时长累计（ns，C2；前台/后台/检查点）
    };

    // 引擎观测快照（GetStats 一次性拷贝）。纯值类型，无并发属性；
    // 各计数为读取瞬间的 relaxed 快照，字段间不保证同一时刻一致。
    struct Stats {
        uint64_t puts = 0, gets = 0, flushes = 0, compactions = 0;  // 写入条数/读次数/flush 次数/归并次数（次）
        WritePathStats write_path;               // 写路径分段耗时（见上）
        size_t memtable_entries = 0;             // 当前活跃 memtable 条数（条）
        size_t memtable_arena_bytes = 0;         // 当前活跃 memtable arena 占用（字节）
        size_t immutable_memtables = 0;          // 当前 immutable 队列长度（个）
        size_t immutable_memtables_peak = 0;     // immutable 队列历史峰值（个，背压健康度）
        uint64_t write_slowdowns = 0;            // 触发 slowdown 短睡次数（次）
        uint64_t write_stops = 0;                // 触发 stop 阻塞次数（次）
        uint64_t user_write_bytes = 0;           // 用户写入 key+value 累计（字节）
        uint64_t flush_bytes = 0;                // flush 产出 SST 累计（字节）
        uint64_t compaction_input_bytes = 0;     // 归并输入累计（字节）；输出/输入 ≈ 写放大
        uint64_t compaction_output_bytes = 0;    // 归并输出累计（字节）
        uint64_t block_reads = 0;                // 下盘块读次数（次，进程级 EngineCounters）
        uint64_t block_read_bytes = 0;           // 下盘读字节（字节，进程级）
        uint64_t block_cache_hits = 0;           // 缓存命中（次，进程级）
        uint64_t prefetch_blocks = 0;            // 预取块数（块，进程级）
        uint64_t prefetch_bytes = 0;             // 预取字节（字节，进程级）
        uint64_t filter_lookups = 0;             // 过滤器查询数（次，本库累计）
        uint64_t filter_rejects = 0;             // 过滤器判不存在（次，当前窗口）
        uint64_t filter_false_positives = 0;     // 假阳性（次，当前窗口）；fpr = fp/(fp+rejects)
        uint64_t filter_hits = 0;                // 过滤器判可能存在（次，当前窗口）
        int tuned_bloom_bits = 0;                // 当前自适应位宽（bit/key）
        uint64_t scheduler_flush_tasks = 0;      // flush 池已完成任务（次）
        uint64_t scheduler_compaction_tasks = 0; // compaction 池已完成任务（次）
        size_t flush_queue_depth = 0;            // flush 池排队深度（个）
        size_t compaction_queue_depth = 0;       // compaction 排队 + 在途（个，backlog 口径）
        size_t active_snapshots = 0;             // B.3: 活跃读快照数（个）；长期不降=快照泄漏信号
        uint64_t io_overlap_events = 0;          // flush 与 compaction 同时在跑的事件数（次）
        std::string memtable_type;               // memtable 实现名（展示）
        std::string filter_kind;                 // 过滤器实现名（展示）
        std::string compaction_io;               // compaction I/O 模式名（pipelined/sync）
        std::vector<uint64_t> level_bytes;       // 各层 SST 总字节（字节，下标=层号）
        std::vector<size_t> level_files;         // 各层文件数（个，下标=层号）
        // 计划 C.3：待归并字节估算（字节）——写停前瞻预警指标（纯观测，不参与
        // 调度）。口径：L0 超出 level0_trigger 的文件数 × L0 平均文件字节
        //（L0 全量下推，超触发部分都要经 L0→L1 重写）+ Σ Ln 超出目标容量字节。
        // 与 write_stops 正相关（soak 验证）；持续上涨预示即将写停。
        uint64_t pending_compaction_bytes = 0;
        // DownForce 决策观测：多任务挑选时候选数与因跨层文件相交被拦截数。
        // 拦截率 = blocked/candidates；高拦截率说明跨层并行被文件冲突锁死。
        uint64_t compaction_conflict_candidates = 0;
        uint64_t compaction_conflict_blocked = 0;
        // 按目标层分解的归并产出（字节，下标=目标层号）——写放大治理依据：
        // 哪一层贡献了最多重写字节。尺寸 = max_levels。
        std::vector<uint64_t> compaction_output_by_level;
        // 按目标层分解的归并任务数（次，下标=目标层号）。
        std::vector<uint64_t> compaction_tasks_by_level;
    };

    // LSM-Tree KV 引擎。同一 db_path 进程间（LOCK 文件）+ 进程内（路径登记）
    // 双重互斥，只允许一个实例。公有读写接口均可多线程并发调用。
    class DB {
    public:
        // 功能: 建目录 → 取 LOCK → 校验选项 → Recover(MANIFEST) → 按代际重放
        // WAL → 建活跃 WAL/memtable → 发布首个 SuperVersion → 启动线程池与后台线程。
        // 参数: opt 配置（按值收走）。失败抛 std::runtime_error / invalid_argument，
        // 不留半开状态（栈上析构释放已取得的文件锁）。
        // 线程安全: 构造须单线程完成后再共享。
        explicit DB(Options opt);
        // B.6 功能: 以只读方式打开既有库，返回可读快照实例（失败抛异常）。
        // 原理: 不取 LOCK、不登记进程内互斥（可与同目录读写实例并存）、不建目录、
        //   不开活动 WAL、不启动后台线程；恢复全程零文件改动（MANIFEST/WAL 尾部
        //   半写一律拒开，绝不修复/截断）。Put/Delete/Write/Flush/Compact 返回
        //   IOError("database is read-only")；Get/GetStats 正常可用。
        // 参数: opt 配置（按值收走）；db_path 必须指向已存在的库目录。
        // 线程安全: 构造须单线程完成后再共享；读接口可并发。
        static std::unique_ptr<DB> OpenReadOnly(Options opt);
        // 功能: 置 shutdown → join 后台线程 → 关线程池 → 尽力 final flush +
        // compact → RAII 释放目录锁与进程内登记。
        // 注意: 析构 noexcept，一切异常吞掉只打日志；db_path 被外部删除或
        // commit 状态不确定时跳过 final flush（避免制造 IOError 噪声）。
        ~DB();

        // 功能: 写入一条 KV。原理: 包装成单条批走 WriteInternal（P1-7 统一路径）。
        // 参数: key/value 原始字节。返回: OK / IOError（背压期 shutdown、盘错等）。
        // 线程安全: 可并发；WAL 组提交自动聚合并发写者。
        // 旧签名等价 WriteOptions{}（持久化口径完全由全局 options.sync_wal 决定）。
        Status Put(const std::string& key, const std::string& value);
        // B.2 按批 sync 重载：wo.sync=true 时本条写入返回前强制 WAL fsync，
        // 即使全局 sync_wal=false 也保证断电不丢本条；默认 false 行为同旧签名。
        Status Put(const std::string& key, const std::string& value, const WriteOptions& wo);
        // 功能: 写入删除墓碑（同 Put 路径，ValueType=kDeletion）。可并发。
        Status Delete(const std::string& key);
        // B.2 按批 sync 重载（语义同 Put 重载）。
        Status Delete(const std::string& key, const WriteOptions& wo);
        // Range Delete: 删除 [begin_key, end_key) 区间内所有 key。
        // 实现: 在 DB 层维护 range tombstone 列表，读路径检查 key 是否被覆盖。
        // WAL 中以 kDeletion + value=end_key 编码（不修改 ValueType 枚举和 SST 格式）。
        // compaction 时被 range tombstone 完全覆盖的旧版本会被丢弃。
        // 线程安全: 可并发，同 Put 路径（write_mu_ 共享锁 + WAL 组提交）。
        Status DeleteRange(const std::string& begin_key, const std::string& end_key);
        // Merge: 对 key 追加一个 merge operand（累加语义由 MergeOperator 定义）。
        // 实现: WAL 中以 kValue + value 带 magic 前缀 \xFD 编码（不修改 ValueType
        //   枚举和 SST 格式）。DB 层维护 per-key operand 列表，读路径收集所有
        //   operand + 基础值后调用 MergeOperator::FullMerge。
        // 线程安全: 可并发，同 Put 路径。
        // 前提: 已调用 SetMergeOperator 设置 merge 操作符，否则返回 InvalidArgument。
        Status Merge(const std::string& key, const std::string& value);
        // 设置 merge 操作符（影响后续 Merge 调用和读路径合并行为）。
        // 必须在打开后、首次 Merge 前调用。
        void SetMergeOperator(const char* name, std::shared_ptr<MergeOperator> op);
        // 整批一次 WAL 组提交：N 条记录只付一次锁/排队/批 I/O 开销。
        // 批内序列号连续递增，磁盘上的 WAL 与逐条 Put/Delete 完全一致。
        // 背压按整批判定一次；批要么全部可见、要么全部不可见。
        // 参数: batch 调用方攒好的批（只读）。返回: OK / IOError。可并发。
        // 注意: 空批直接返回 OK；WAL 失败时已分配的序列号段被跳过（空洞无害）。
        Status Write(const WriteBatch& batch);
        // B.2 按批 sync 重载：本批 sync 要求与组内其他写者取最高——同批合并
        // 落盘时任一写者要求 sync 即整批 fsync（只多不少，语义安全）。
        Status Write(const WriteBatch& batch, const WriteOptions& wo);
        // 功能: 点查。原理: SuperVersion 无锁读视图 + acquire 快照序列号（5.5），
        // 查找顺序 活跃 memtable → immutable（新→旧）→ L0（重叠，新→旧线性）→
        // L1+（无重叠层二分；重叠层按文件号降序线性，依据实际布局而非配置）。
        // 参数: key 目标键；value 出参（命中 kValue 才写）。
        // 返回: OK 命中 / NotFound 不存在或墓碑 / IOError 读盘失败。
        // 线程安全: 可并发，读路径不拿写锁（仅 GetReadView 短暂持视图管理锁）。
        Status Get(const std::string& key, std::string* value);
        // MultiGet: 批量点查——一次获取多个 key，共享一次 SuperVersion ref/unref，
        // 减少 GetReadView 的锁开销。results 大小必须与 keys 相同。
        // 每个 results[i] 对应 keys[i] 的查询结果（OK/NotFound/IOError）。
        // 线程安全: 可并发，与 Get 相同的读路径，仅共享视图获取。
        void MultiGet(const std::vector<std::string>& keys,
            std::vector<std::pair<Status, std::string>>* results);
        // 快照版 MultiGet：在指定快照一致性视图下批量点查。
        void MultiGet(const std::vector<std::string>& keys,
            std::vector<std::pair<Status, std::string>>* results, const Snapshot* snap);
        // B.3 快照读重载：在指定快照的一致性视图下点查（只看 seq <= 快照值
        // 的最新记录）。snap=nullptr 与两参版完全同路径（acquire 取当前 seq）。
        // 快照期间写入/删除/flush/compaction 均不影响快照读结果（compaction
        // 按注册表保留被快照引用的旧版本）。可并发。
        Status Get(const std::string& key, std::string* value, const Snapshot* snap);
        // B.3 功能: 取一个读快照——固定当前已连续完成的序列水位（C0.1：
        // 水位以下的所有序列号均已完成 memtable 插入）并登记注册表。
        // 返回: 快照句柄（调用方拥有，delete 或 ReleaseSnapshot 释放；
        //   句柄析构自动注销，RAII 防泄漏）。线程安全: 可并发。
        // 注意: 快照仅进程内有效（不写盘）；重开库后旧句柄不得再用于读。
        //   长期持有快照会阻止 compaction 回收对应旧版本（空间放大），
        //   用完尽快释放；GetStats().active_snapshots 可观测活跃数。
        const Snapshot* GetSnapshot();
        // B.3 功能: 显式释放快照（等价 delete snap；析构即从注册表注销）。
        // 参数: snap 本库 GetSnapshot 返回的句柄；nullptr 无操作。
        // 线程安全: 可并发；同一句柄只能释放一次（重复释放是未定义行为）。
        void ReleaseSnapshot(const Snapshot* snap);
        // 功能: 强制把活跃 memtable 轮转成 immutable 并刷完整个队列（同步阻塞）。
        // 原理: RotateMemtable 后持 flush_mu_ 循环 flush，直到队列空。
        // 返回: OK / 轮转或 flush 的错误。线程安全: 可并发（flush_mu_ 串行化）。
        Status Flush();
        // 功能: 同步执行 compaction 直到策略选不出任务。持 compaction_mu_，
        // 与后台 compaction 互斥。返回: OK / IOError。可并发调用（锁内串行）。
        Status Compact();
        // 计划 C.2: 运行期调整后台 SST 写限速（字节/秒；0=不限速）。
        // 只影响 flush/compaction 输出，不影响 WAL 前台写。可并发。
        void SetBackgroundWriteRate(uint64_t bytes_per_sec) {
            rate_limiter_.SetRate(bytes_per_sec);
        }
        // 计划 C.6: 创建 DB 级归并迭代器（全库 user key 升序范围扫描）。
        // snap 非空时按快照序列号读（一致性扫描）；nullptr 取当前连续完成
        // 水位（创建瞬间的已提交视图）。迭代器持有读视图引用，遍历期间
        // flush/compaction 不阻塞。调用方 delete 释放（或 unique_ptr 持有）。
        // 线程安全: 可并发创建；单个迭代器仅一个线程使用。
        DBIterator* NewIterator(const Snapshot* snap = nullptr);
        // ★ B.4 功能: 创建一致性检查点——把当前全部已确认写入固化后的库状态
        //   （SST + MANIFEST + CURRENT + 空 WAL 占位）落进独立目录 dir，
        //   检查点可被 DB/OpenReadOnly 独立打开，与主库此后的一切写删/归并/
        //   重启清理互不影响。
        // 原理: Flush 排空 → 持 compaction_mu_+flush_mu_ 冻结布局 → 元数据
        //   一致性复制 → SST 逐个硬链接（跨卷/不支持时回退全量复制）。
        //   硬链接共享底层数据：主库删文件只删目录项，检查点链接仍可读。
        // 参数: dir 检查点目录（不存在则逐层创建；已存在必须为空；不得等于
        //   主库目录，规范化比较）。
        // 返回: OK / IOError（只读实例、commit 不确定、I/O 失败）/
        //   InvalidArgument（空路径、目标非空、与主库同目录）。
        // 线程安全: 可并发；创建期间正常写入不阻塞（flush 与布局冻结段除外），
        //   检查点内容 = Flush 完成瞬间的一致性点，其后的写入不进检查点。
        // 注意: 失败时 best-effort 清理已建文件，目录本身保留；磁盘格式零变化。
        Status CreateCheckpoint(const std::string& dir);
        // 用当前假阳性窗口调整后续 SSTable 的 bloom bits。后台循环也会调用。
        // 原理: FilterPolicy::Tune 按窗口 fpr ±1 bit（standard 策略为空操作），
        // 结果写 filter_telemetry_->tuned_bits（relaxed），建表时消费。
        // 线程安全: 可并发（后台与手动同时调只影响调参节奏，无正确性问题）。
        void RetuneFilter();

        // 功能: 汇总观测快照（原子计数 relaxed 读 + 短暂持锁读队列/层布局）。
        // 返回: Stats 值拷贝。线程安全: const 可并发（mutable 锁）。
        Stats GetStats() const;
        // D.2: 属性字符串接口——把 GetStats 等观测数据文本化，对接监控文本采集。
        // 支持的属性名:
        //   "lsm.stats"        全量计数（puts/gets/flushes/compactions/字节/背压等）
        //   "lsm.level-files"  各层文件数（L0=.. L1=.. ...）
        //   "lsm.level-bytes"  各层 SST 字节
        //   "lsm.write-path"   写路径分段耗时占比
        //   "lsm.compaction"   归并输入/输出字节、写放大、分层产出、冲突拦截
        //   "lsm.pending"      待归并字节估算（写停预警）
        // 返回: OK 且 *value 填文本；未知属性名返回 InvalidArgument。
        // 线程安全: const 可并发（内部走 GetStats 同一快照口径）。
        Status GetProperty(const std::string& name, std::string* value) const;
        std::string CompactionPolicyName() const { return policy_->Name(); }  // compaction 策略名（构造后不变）
        std::string MemTableTypeName() const { return lsm::MemTableTypeName(opt_.memtable_type); }  // memtable 实现名
        // 过滤器实现名；policy 未建时按配置枚举回退。只读，可并发。
        std::string FilterKindName() const {
            return filter_policy_ ? filter_policy_->Name() : lsm::FilterKindName(opt_.filter_kind);
        }
        // compaction I/O 模式名（pipelined/sync）；未建时返回空串。只读，可并发。
        std::string CompactionIOName() const {
            return compaction_io_ ? compaction_io_->Name() : std::string{};
        }
        // 当前自适应 bloom 位宽（bit/key）；无遥测时回落配置初值。relaxed 只读。
        int TunedBloomBits() const {
            return filter_telemetry_ ? filter_telemetry_->tuned_bits.load(std::memory_order_relaxed)
                                     : opt_.bloom_bits_per_key;
        }

    private:
        // C2 计时守卫：compaction_mu_ 持有时长（临界区全程）。覆盖工单/
        // 前台 Compact/析构收尾；collect=false 时不取时、零开销。
        // ★ C.1 并行 Run 段的放/回锁必须经本守卫的 lk（单一所有权）：
        //   曾用第二个 unique_lock(defer_lock) 接管同一 mutex 再 unlock，
        //   外层 lk.owns_ 仍为 true，回锁后双守卫析构双重解锁 → UB
        //   （实测 ~10% 间歇 0xc0000409：unlock 抛 EPERM 从线程逃逸
        //   terminate）。UnlockForParallelRun/RelockAfterParallelRun
        //   保证任何时刻只有一个守卫自认所有者。
        struct TimedCompactionLock {
            std::unique_lock<std::mutex> lk;
            std::atomic<uint64_t>& counter;
            std::chrono::steady_clock::time_point started;
            bool collect;
            TimedCompactionLock(std::mutex& m, std::atomic<uint64_t>& c, bool collect_stats)
                : lk(m), counter(c),
                started(collect_stats ? std::chrono::steady_clock::now()
                    : std::chrono::steady_clock::time_point{}),
                collect(collect_stats) {
            }
            ~TimedCompactionLock() {
                if (collect) {
                    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - started).count();
                    counter.fetch_add(static_cast<uint64_t>(ns), std::memory_order_relaxed);
                }
            }
            void UnlockForParallelRun() { lk.unlock(); }
            void RelockAfterParallelRun() { lk.lock(); }
        };

        // B.6 全量构造（私有）：read_only=true 走只读分支——跳过建目录/LOCK/
        // 进程内登记/活动 WAL/后台线程，恢复零文件改动；由公有 DB(opt) 与
        // OpenReadOnly 工厂委托调用。
        DB(Options opt, bool read_only);

        // 待刷盘的冻结 memtable 及其 WAL 代际信息。入队后内容不再变化。
        struct ImmutableMemTable {
            std::shared_ptr<MemTable> memtable;   // 冻结表（shared_ptr 让读视图可继续引用）
            uint64_t minimum_log_number = 0;      // 覆盖本表数据的最低 WAL 代际；刷完即可删更旧 WAL
            uint64_t last_sequence = 0;           // 本表最大序列号；提交 VersionEdit 时写入 MANIFEST
            // C2 计时：入队时刻（steady_clock 纪元毫秒；0=未记录，如恢复期）。
            // flush 弹出时据此累计「入队→发布」延迟，仅统计开关打开时非零。
            int64_t enqueued_ms = 0;
        };

        // 功能: 背压闸门。原理: 三档判定——immutable ≥ stop 阻塞等 flush
        //（memtable_cv_ 50ms 周期）；≥ slowdown 且 L0 达到
        // ShouldApplyWriteSlowdown 的门槛才短睡 WriteSlowdownDelayMs；
        // compaction backlog（排队+在途）≥ max_compaction_backlog 再短睡。
        // P1-5 开启时先走原子镜像快路径，无压力零锁直接放行。
        // 返回: OK 可写 / IOError（shutdown 或 commit 状态不确定）。
        // 线程安全: 可并发；慢路径持 memtable_mu_。
        Status WaitForWriteCapacity();
        // 单条与批量共用的写入主体。entries 为空时直接返回 OK。
        // 原理: 循环｛背压 → write_mu_ 共享锁 → 复查 stop 阈值（不满足则
        // 解锁重试）→ WAL Append/AppendBatch 领连续序列号 → memtable Add
        //（跳表分片锁并发 / flat 表 memtable_mu_ 串行）→ CompleteSequenceRange
        // 推进 seq_ 与连续完成水位（C0.1）→ 达阈值则解共享锁后 RotateMemtable +
        // ScheduleFlush｝。
        // 线程安全: 可并发。WAL 失败时号段记为已消耗（CompleteSequenceRange）。
        // 参数: sync 本批显式持久化要求（wo.sync）；全局 sync_wal 由 WAL
        //       构造时的 sync_ 承载，落盘判定在 WAL 内合成（预算模式不削弱
        //       显式要求）。组提交合并批内取最高要求（B.2）。
        Status WriteInternal(const std::vector<WriteBatch::Entry>& entries, bool sync);
        // 功能: 冻结活跃 memtable 入 immutable 队列，换新表与新 WAL。
        // 原理: P1-6 开启时先 rotate_mu_ 串行做「领文件号 + 建 WAL + SyncDir」
        //（不持 write_mu_，写入不陪等）；指针替换段仍持 write_mu_ 独占 +
        // memtable_mu_（跳表快路径 Add 不持锁，靠独占期无写者保证安全）。
        // 返回: OK / kBusy（他人已轮转）/ IOError。空表直接 OK。
        Status RotateMemtable();
        // 功能: 串行刷队首 immutable：建 SST → LogAndApply（AddFile L0 +
        // SetLastSequence + SetLogNumber）→ 弹队列 → 发布新 SuperVersion →
        // 清理旧 WAL → 触发 compaction。线程安全: 调用方须持 flush_mu_。
        Status FlushOldestImmutable();
        // 构建单个 immutable 的 SST。不触碰共享状态，可在锁外并行调用。
        // 参数: pending 冻结表；path 输出路径；file_number 已领文件号（仅日志用）；
        // smallest/largest 出参 internal key 边界；size 出参文件字节；
        // reader_out 出参已打开的 TableReader。失败删除半成品文件。
        // defer_sync=true 时设备落盘推迟：builder_out 返回未析构的构建器，
        // 调用方须在 LogAndApply 前对每个 builder 调 SyncAndClose（批量
        // flush 把同批文件的 FlushFileBuffers 集中执行，摊薄设备同步成本）。
        // defer_sync=false（默认）行为与历史完全一致，builder_out 可为空。
        Status BuildImmutableSst(const ImmutableMemTable& pending,
            const std::string& path, uint64_t file_number,
            std::string* smallest, std::string* largest, uint64_t* size,
            std::shared_ptr<TableReader>* reader_out,
            bool defer_sync = false,
            std::unique_ptr<TableBuilder>* builder_out = nullptr);
        // P1-4：并行构建多个 immutable 的 SST，再按队列顺序串行提交。
        // 原理: 构建是纯计算+I/O 可并行；VersionEdit 的 last_sequence/log_number
        // 必须单调、队列只能从队首弹出，故提交严格串行。任一构建失败整批
        // 放弃并删已建文件，退回串行路径重试。
        // 参数: max_builders 本批最多构建个数。调用方须持 flush_mu_。
        Status FlushImmutablesParallel(size_t max_builders);
        // 功能: 删除代际 < minimum_log_number 的 WAL（含遗留 wal.log）。
        // 参数: minimum_log_number 仍需保留的最低代际；0 = 不清理。
        // 线程安全: flush 提交后调用（flush_mu_ 内），文件名判定无共享写。
        Status CleanupObsoleteWals(uint64_t minimum_log_number);
        // 功能: 置 flush_pending + 唤醒后台循环 + 直接尝试投递 flush 任务。可并发。
        void   ScheduleFlush();
        // 功能: PickCompaction → DoCompaction；每轮在局部 Options 副本上刷新
        // observed_write_read_ratio 并发布新 SuperVersion（opt_ 本体只读，
        // 避免与 flush 线程整拷 opt_ 竞争）。
        // C0.2: drain=true 循环到策略选不出任务（前台 Compact/析构收尾用）；
        // drain=false 只做一轮即返回（后台工单用），剩余工作经 pending 续投
        // 与后台巡检分轮消化，避免单个工单长时间独占 compaction_mu_。
        // 线程安全: 调用方须经 owner 守卫持 compaction_mu_（名字中 Locked 即指此）。
        // owner: 持锁计时守卫。C.1 并行 Run 段经 owner->lk 放/回锁——
        //   所有权始终单一（修复双重解锁 UB，见 TimedCompactionLock 注释）。
        Status CompactLocked(TimedCompactionLock* owner, bool drain = true);
        // 功能: 执行一次归并：建文件号索引（4.5）→ compaction_io_->Run 归并
        // 输出 → SyncDir → 打开输出 reader → LogAndApply → 逐出缓存并删旧文件。
        // 注意: LogAndApply 失败时保留输入输出文件（防误删已提交数据）。
        // 线程安全: 调用方须持 compaction_mu_。
        Status DoCompaction(const CompactionPolicy::Input& input);

        // C.1 并行归并任务：Prepare 在 compaction_mu_ 内收集输入 reader/快照，
        // Run 在锁外执行（多任务可并行），Commit 重新持 compaction_mu_ 串行提交。
        struct CompactionJob {
            CompactionPolicy::Input input;                  // 策略选定的任务
            std::vector<std::shared_ptr<TableReader>> readers;  // 输入读取器（保活）
            std::unordered_map<uint64_t, int> input_levels; // 输入文件号→所在层（提交 DeleteFile 用）
            Options build_opt;                              // 目标层建表选项
            std::vector<VersionEdit::FileMeta> outputs;     // Run 产物（待提交）
            uint64_t input_bytes = 0;                       // 输入字节（统计）
            Status status;                                  // Run 结果
        };
        // 功能: 收集输入 reader、注入活跃快照、派生建表选项（不执行归并）。
        // 线程安全: 调用方须持 compaction_mu_（读版本与快照注册表）。
        Status PrepareCompactionJob(const CompactionPolicy::Input& input, CompactionJob* job);
        // 功能: 锁外执行归并（compaction_io_->Run）。多任务文件集互不相交，
        //   可并行；取号回调内部短持 file_number_mu_，block cache 自身线程安全。
        // 线程安全: 不持 compaction_mu_；job 为本任务私有。
        void RunCompactionJob(CompactionJob* job);
        // 功能: SyncDir → 打开输出 reader → LogAndApply → 逐出缓存并删旧文件。
        // 注意: LogAndApply 失败保留输入输出（防误删已提交数据）。
        // 线程安全: 调用方须持 compaction_mu_（MANIFEST 提交串行）。
        Status CommitCompactionJob(CompactionJob* job);
        // C5: 采样 hybrid 读写比。hybrid_ratio_window>0 且窗口增量样本 ≥64
        //   时用短窗口增量比（负载转型及时响应），否则回退全生命周期累计比。
        //   每次采样推进窗口基线。线程安全: 调用方须持 compaction_mu_。
        double SampleWriteReadRatio();
        // 功能: 后台守护循环：bg_interval_ms 周期/被唤醒 → 检查轮转与 flush
        // 需求 → 补投 compaction → PurgeObsolete 旧读视图 → RetuneFilter。
        // 线程安全: 仅 bg_ 单线程执行；shutdown_ acquire 读控制退出。
        void   BackgroundLoop();
        // 功能: 置 compaction_pending 并尝试投递归并任务。可并发。
        void   ScheduleCompaction();
        // 功能: 投递 flush 任务（CAS flush_inflight_ 保证同时只有一个在途；
        // 尊重失败重试冷却 flush_retry_not_before_ms_）。任务完成后若还有
        // 积压则自续投。线程安全: 可并发，CAS acq_rel。
        void   ScheduleFlushWork();
        // 功能: 投递 compaction 任务（CAS compaction_inflight_ 单在途）；
        // 完成后 pending 仍置位则自续投。可并发。
        void   ScheduleCompactionWork();
        // 功能: flush 任务体：必要时先轮转 → 持 flush_mu_ → 按配置走并行/串行
        // flush；失败设置 bg_interval_ms 重试冷却。
        // 返回: true 可继续续投；false 失败/需冷却。仅 flush 池线程执行。
        bool   FlushWorkerBody();
        // 功能: compaction 任务体：清 pending → 持 compaction_mu_ →
        // CompactLocked(false) 单轮归并（C0.2）；仍有活则置 pending 续投；
        // 期间累计 flush/compaction 重叠事件。仅 compaction 池线程执行。
        void   CompactionWorkerBody();
        // 功能: 派生建表选项：按层套用 FilterPolicy::BitsForLevel（自适应按层
        // 倾斜位宽）。参数: level 目标层号。返回: Options 副本。只读，可并发。
        Options TableBuildOptions(int level) const;
        // B.3: 两参 Get 与快照 Get 的共用读主体——按给定快照序列号做
        // MVCC 点查（memtable 与 SST 都过滤 seq <= snap_seq）。可并发。
        Status GetAtSequence(const std::string& key, std::string* value,
            uint64_t snap_seq);
        // MultiGet 内部主体: 共享 SuperVersion 的批量点查。
        // 调用方须已通过 GetReadView 获取 sv 并在结束后 Unref。
        // 单 key 查找逻辑与 GetAtSequence 一致，但跳过 GetReadView/Unref。
        void MultiGetAtSequence(SuperVersion* sv, const std::string& key,
            std::string* value, Status* status, uint64_t snap_seq);
        // Range Delete 辅助: 检查 key 是否被某个 seq <= snap_seq 的 range tombstone 覆盖。
        // 查询 memtable meta 区域 + SST meta block（不再使用 DB 层列表）。
        bool IsCoveredByRangeTombstone(SuperVersion* sv, const std::string& key,
            uint64_t snap_seq) const;
        // Merge Operator 辅助: 检查 key 是否有 seq <= snap_seq 的 merge operand。
        // 查询 memtable meta 区域 + SST meta block（不再使用 DB 层列表）。
        // 如果有，收集所有 operand + 基础值（base_value 来自 memtable/SST 查找的
        //   最近 Put），调用 MergeOperator::FullMerge 计算最终值。
        bool TryMerge(SuperVersion* sv, const std::string& key, uint64_t snap_seq,
            bool has_base, const std::string& base_value,
            std::string* out_value) const;
        // 功能: 用当前 mem/imm/version 组合新建 SuperVersion 并 Install 给
        // version_mgr_（旧视图延迟到无读者时释放）。
        // 线程安全: 名字中 Locked 指调用方须持 memtable_mu_（构造后/轮转/flush 路径）。
        void   PublishSuperVersionLocked();
        // C0.1 功能: 登记一个批的序列号区间 [first, last] 完成（memtable 插入
        // 全部结束，或 WAL 失败记为已消耗），推进 seq_（只前进不后退）并把
        // 连续完成前缀吸收进完成水位 completed_seq_；乱序批由挂起集合补发。
        // 线程安全: 可并发；watermark_mu_ 短临界区，与 memtable_mu_/write_mu_ 独立。
        void   CompleteSequenceRange(uint64_t first, uint64_t last);

        // ★ 成员声明顺序即构造顺序：block_cache_ 必须在 versions_ 之前
        // B.6 只读标志：构造期确定后不变。true 时写接口全部拒绝、析构跳过
        // final flush/compact；声明在 opt_ 之前保证初始化列表顺序合法。
        const bool read_only_ = false;
        Options opt_;                             // 配置副本；构造后严格只读（观测读写比经 CompactLocked 内局部副本传给策略，不回填 opt_）
        // 全局已完成最大序列号（并发批乱序完成取最大者，可能覆盖在途号段）。
        // 写侧在 CompleteSequenceRange 内 release store，读侧普通 Get 用
        // acquire load（5.5 配对）；MANIFEST LastSequence 与轮转亦用此值。
        // 快照取数源见 completed_seq_（C0.1）。
        std::atomic<uint64_t> seq_{ 0 };
        // C0.1: 连续完成水位——<= 该值的所有序列号其 memtable 插入均已完成
        //（或失败记为已消耗）。GetSnapshot 以此为源（acquire，与
        // CompleteSequenceRange 的 release 配对）：快照不覆盖在途号段，
        // 杜绝「快照覆盖了尚未插完的批」导致的内容随时间变化（空洞）。
        std::atomic<uint64_t> completed_seq_{ 0 };
        std::mutex watermark_mu_;                  // 保护 next_expected_/completed_ranges_，串行化水位推进
        uint64_t next_expected_ = 1;               // 尚未被水位吸收的最小序列号（水位 = next_expected_-1）
        // 挂起的已完成区间（first, last），按 first 升序。只保留与水位不连续的
        // 区间，通常为空或少数在途批。用 vector 而不是 map：并发完成时每条
        // 写入都可能挂一个区间，map 节点分配会变成写路径上的堆分配。
        // 区间互不重叠（WAL 分配串行），在途批数量级等于写线程数。
        std::vector<std::pair<uint64_t, uint64_t>> completed_ranges_;

        // B.3: 活跃读快照注册表（shared_ptr 共享给每个 Snapshot 句柄，
        // 句柄晚于 DB 析构也不悬空）。compaction 经 Sorted() 取升序快照
        // 列表做版本保留判定；GetStats 经 Count() 暴露活跃快照数。
        std::shared_ptr<SnapshotRegistry> snapshots_ = std::make_shared<SnapshotRegistry>();

    public:
        // 功能: immutable 已达 slowdown 阈值时，是否还要短睡。
        // 原理: 只看队列会在 flush 正常（队列常停在 2）时给每个 Put 加 1ms。
        // 与 intra-L0 同一门槛：L0 文件数 >= max(level0_trigger*2, 4) 才睡。
        // slowdown 阈值为 0 表示关闭。stop 档不走这里。
        static bool ShouldApplyWriteSlowdown(size_t immutable_count, size_t l0_files,
            size_t immutable_slowdown_threshold, int level0_trigger) noexcept {
            if (immutable_slowdown_threshold == 0) return false;
            if (immutable_count < immutable_slowdown_threshold) return false;
            const int trigger = level0_trigger > 0 ? level0_trigger : 1;
            long long gate = static_cast<long long>(trigger) * 2;
            if (gate < 4) gate = 4;
            return l0_files >= static_cast<size_t>(gate);
        }
        // 功能: slowdown 短睡毫秒。L0 越深越长，按 l0/trigger 计算，封顶 5，
        // 且不低于 write_slowdown_delay_ms（配置被调大时不被这里改短）。
        static uint32_t WriteSlowdownDelayMs(size_t l0_files, int level0_trigger,
            uint32_t configured_delay_ms) noexcept {
            const int trigger = level0_trigger > 0 ? level0_trigger : 1;
            size_t units = l0_files / static_cast<size_t>(trigger);
            if (units < 1) units = 1;
            if (units > 5) units = 5;
            uint32_t delay = static_cast<uint32_t>(units);
            if (delay < configured_delay_ms) delay = configured_delay_ms;
            return delay;
        }

    private:
        mutable std::mutex memtable_mu_;          // 保护 mutable_mem_/immutable_mems_/log number；★ mutable：GetStats() const 需要
        std::shared_ptr<MemTable> mutable_mem_;   // 活跃 memtable；指针替换受 memtable_mu_ + write_mu_ 独占双重保护
        std::vector<ImmutableMemTable> immutable_mems_;  // 冻结表 FIFO 队列（旧→新）；受 memtable_mu_ 保护，只从队首弹出
        // immutable_mems_.size() 的原子镜像，供背压快路径无锁读。
        // 只在 memtable_mu_ 内随队列增删同步更新。
        // 写 release / 读 acquire：确保读者看到计数时队列内容已可见。
        std::atomic<size_t> immutable_count_{ 0 };
        // Merge Operator: per-key 的合并算子。
        // range tombstone 和 merge operand 存储在 memtable/SST 的 meta block 中，
        // 不再使用 DB 层列表（range_tombstones_/merge_operands_ 已移除）。
        std::shared_ptr<MergeOperator> merge_op_;
        // Version L0 文件数的原子镜像，供背压快路径无锁读。
        // 只在 PublishSuperVersionLocked 里随新版本发布（release），
        // 写路径 acquire 读。避免每个 Put 调用 VersionSet::Current()（那会拿版本锁）。
        std::atomic<size_t> l0_file_count_{ 0 };
        uint64_t mutable_log_number_ = 0;         // 活跃 memtable 对应的最低 WAL 代际；受 memtable_mu_ 保护
        uint64_t current_wal_number_ = 0;         // 当前 WAL 文件代际号；受 memtable_mu_ 保护

        // 写者持共享锁并发写；轮转的指针替换段持独占锁（跳表快路径 Add
        // 不持 memtable_mu_，靠独占期无写者保证 shared_ptr 赋值安全）。
        mutable std::shared_mutex write_mu_;
        // P1-6：串行化「轮转 I/O」本身，避免多个写者同时各建一个 WAL。
        // 持有它时不持 write_mu_，因此不阻塞正常写入。
        std::mutex rotate_mu_;
        std::mutex flush_mu_;                     // 串行化 flush 提交（前台 Flush 与后台任务共用）；保证 WAL 代际单调
        std::mutex file_number_mu_;               // 串行化 NewFileNumber（MANIFEST 预留号段的领取）
        std::condition_variable memtable_cv_;     // flush 弹队列/轮转后 notify_all，唤醒 stop 档写者（配 memtable_mu_）

        std::unique_ptr<WAL> wal_;                // 活跃 WAL；指针替换在 write_mu_ 独占 + memtable_mu_ 内；Append 自身线程安全

        std::shared_ptr<ShardedLRUCache> block_cache_;   // 分片 LRU 块缓存；★ 在 versions_ 之前（其构造引用它）
        VersionSet versions_;                             // 版本集 + MANIFEST；★ 用初始化列表构造；内部自带 mu_
        VersionManager version_mgr_;                      // SuperVersion 读视图管理（短暂持锁取视图 + 引用计数延迟释放）

        std::unique_ptr<CompactionPolicy> policy_;        // 选文件策略（leveled/tiered/hybrid）；构造后不变，方法只读可并发
        std::unique_ptr<CompactionIO> compaction_io_;     // 归并 I/O 执行器（pipelined/sync）；仅 compaction_mu_ 内调用
        // C.2: 后台写限速器（flush/compaction 共享；0=不限速）。生命周期覆盖
        // 全部 TableBuilder（成员先于后台线程构造、后于其析构）。
        RateLimiter rate_limiter_{ 0 };
        std::unique_ptr<FilterPolicy> filter_policy_;     // 过滤器策略（位宽按层倾斜 + Tune）；无状态方法可并发
        std::shared_ptr<FilterTelemetry> filter_telemetry_;  // 过滤器遥测；与各 TableReader 共享，字段全 atomic relaxed

        // scheduler_ 必须在 bg_ 之前声明：析构时先 join bg_，再拆线程池。
        std::unique_ptr<BackgroundScheduler> scheduler_;  // flush/compaction 双线程池；Submit 可并发
        std::atomic<bool> shutdown_{ false };             // 关闭标志；析构 release 置位，各处 acquire 读后拒写/退循环
        std::mutex background_mu_;                        // 后台循环 cv 等待配套锁
        std::condition_variable background_cv_;           // ScheduleFlush/析构唤醒后台循环
        std::jthread bg_;                                 // 后台守护线程（BackgroundLoop）；jthread 析构自动 join 兜底
        std::mutex compaction_mu_;                        // 同一 DB 同时只跑一个 compaction（前台 Compact 与后台共用）
        std::atomic<bool> compaction_pending_{ false };   // 归并待办标志；release 置位 / acquire 读，任务体开头清位
        std::atomic<bool> flush_pending_{ false };        // flush 待办标志；后台循环每轮清位
        std::atomic<bool> flush_inflight_{ false };       // flush 任务单在途闸门；CAS acq_rel 抢占，完成 release 复位
        std::atomic<bool> compaction_inflight_{ false };  // compaction 任务单在途闸门；同上；背压快路径读它计在途数
        // 上一轮 L0 内部合并没有减少文件数。下一轮改走全量 L0→L1，
        // 否则 max_file_size 切出来的输出不少于输入时会永远重写。
        std::atomic<bool> intra_l0_unproductive_{ false };
        std::atomic<int64_t> flush_retry_not_before_ms_{ 0 };  // flush 失败重试冷却截止（steady_clock 毫秒）；release 写 / acquire 读
        // C4: compaction 失败重试冷却截止（同 flush 先例）。失败后 bg_interval_ms
        // 窗口内拒绝投单，避免盘错/损坏时后台高频空转重试；窗口过后由巡检拉起。
        std::atomic<int64_t> compaction_retry_not_before_ms_{ 0 };

        // D.1: 事件日志分发——logger 回调优先，其次 log_path 文件，皆空回退
        //   stderr（保持改造前行为）。仅事件点调用，热路径零开销。线程安全。
        void LogEvent(LogLevel level, const std::string& msg) const;
        // D.3: 后台错误通知——记 ERROR 日志 + 调 background_error_handler（若设）。
        //   回调契约：内部禁止再入 DB 写接口。不改变 commit_state_uncertain 保护态。
        void NotifyBackgroundError(const Status& st) const;
        // D.1: 文件 logger（log_path 非空且无回调时构造）；mutable 因 LogEvent const。
        mutable std::unique_ptr<FileLogger> file_logger_;
        // C5: hybrid 短窗口观测基线（上次采样时的累计 puts/gets）。仅
        // compaction_mu_ 持有者读写（CompactLocked/CompactionWorkerBody），
        // 用普通成员即可；窗口增量 = 当前累计 - 基线。
        uint64_t ratio_window_puts_ = 0;
        uint64_t ratio_window_gets_ = 0;
        std::atomic<int> flush_running_{ 0 };             // 正在执行的 flush 数（个）；acq_rel 增减，用于统计 I/O 重叠
        std::atomic<int> compaction_running_{ 0 };        // 正在执行的 compaction 数（个）；同上

        // 原子计数集合。全部 relaxed fetch_add/load：纯观测量，不承载数据
        // 同步；热路径开销一条 lock add。字段含义与 Stats/WritePathStats 对应。
        struct AtomicStats {
            std::atomic<uint64_t> puts{ 0 };                  // 写入条数（条，含批内每条与 Delete）
            std::atomic<uint64_t> gets{ 0 };                  // Get 调用次数（次）
            std::atomic<uint64_t> flushes{ 0 };               // 成功 flush 的 immutable 个数（个）
            std::atomic<uint64_t> compactions{ 0 };           // 成功完成的归并任务数（次）
            std::atomic<uint64_t> write_slowdowns{ 0 };       // slowdown 短睡次数（次）
            std::atomic<uint64_t> write_stops{ 0 };           // stop 阻塞次数（次）
            std::atomic<uint64_t> capacity_wait_ns{ 0 };      // 背压等待累计（ns）
            std::atomic<uint64_t> write_lock_wait_ns{ 0 };    // write_mu_ 共享锁等待（ns）
            std::atomic<uint64_t> wal_append_ns{ 0 };         // WAL Append 全程（ns）
            std::atomic<uint64_t> memtable_lock_wait_ns{ 0 }; // memtable_mu_ 等待（ns）
            std::atomic<uint64_t> memtable_add_ns{ 0 };       // memtable Add 累计（ns）
            std::atomic<uint64_t> rotation_ns{ 0 };           // 前台轮转耗时（ns）
            // 以下 WAL 细分项在轮转时从旧 WAL 收割累计；活跃 WAL 的实时值
            // 由 GetStats 现场相加，避免每次 Append 跨对象累加。
            std::atomic<uint64_t> wal_mutex_wait_ns{ 0 };     // WAL 组提交锁等待（ns，已轮转代际累计）
            std::atomic<uint64_t> wal_queue_wait_ns{ 0 };     // 跟随者等票号（ns，同上）
            std::atomic<uint64_t> wal_append_io_ns{ 0 };      // leader 写盘 I/O（ns，同上）
            std::atomic<uint64_t> wal_sync_ns{ 0 };           // WAL fsync（ns，同上）
            std::atomic<uint64_t> wal_batches{ 0 };           // WAL 批次数（批，同上）
            std::atomic<uint64_t> wal_records{ 0 };           // WAL 记录数（条，同上）
            std::atomic<uint64_t> background_flush_ns{ 0 };   // 后台 flush 耗时（ns）
            std::atomic<uint64_t> background_flushes{ 0 };    // 后台 flush 轮次（次）
            std::atomic<uint64_t> flush_mutex_wait_ns{ 0 };   // flush_mu_ 获取等待（ns，C2）
            std::atomic<uint64_t> immutable_publish_ns{ 0 };  // immutable 入队→发布延迟（ns，C2）
            std::atomic<uint64_t> compaction_lock_hold_ns{ 0 }; // compaction_mu_ 持有时长（ns，C2）
            std::atomic<size_t> immutable_memtables_peak{ 0 };  // 队列峰值（个）；CAS 循环取 max
            std::atomic<uint64_t> user_write_bytes{ 0 };      // 用户 key+value 字节累计（字节）
            std::atomic<uint64_t> flush_bytes{ 0 };           // flush 输出字节（字节）
            std::atomic<uint64_t> compaction_input_bytes{ 0 };   // 归并输入字节（字节）
            std::atomic<uint64_t> compaction_output_bytes{ 0 };  // 归并输出字节（字节）
            // 按目标层分解的归并产出/任务数（写放大治理观测）。固定 16 槽
            //（max_levels 默认 7；越界层号钳到末槽，纯观测不影响正确性）。
            static constexpr size_t kLevelStatSlots = 16;
            std::atomic<uint64_t> compaction_output_by_level[kLevelStatSlots]{};
            std::atomic<uint64_t> compaction_tasks_by_level[kLevelStatSlots]{};
            std::atomic<uint64_t> overlap_events{ 0 };        // flush/compaction 重叠事件（次）
        };
        mutable AtomicStats stats_;               // ★ mutable：GetStats() const 只读快照需要

        // ★ db_path/LOCK 的进程间互斥句柄（POSIX 是编码后的 fd，Windows 是 HANDLE）。
        // 构造时获取、析构时释放，保证同一个目录只有一个 DB 实例在写。
        void* lock_handle_ = nullptr;

        // ★ 同进程重复打开防护。POSIX fcntl 与 Windows LockFileEx 的语义不同：
        // 前者按进程记账，同进程第二个 fd 会直接拿到锁；后者按句柄记账，会失败。
        // 为了让两个平台行为一致（都拒绝重复打开），在进程内再登记一份路径。
        // 只在构造成功后置位、析构开头复位；构造中途抛异常时不置位，
        // 由栈上对象的析构释放已取得的文件锁。
        bool lock_registered_ = false;  // 是否已登记进程内路径表；仅构造/析构线程访问
        std::string lock_key_;          // 规范化后的目录键（Windows 统一小写正斜杠）；构造后不变
    };

} // namespace lsm