// ============================================================================
// 文件: include/lsm/options.h
// 模块: 引擎配置项
// 职责: 集中定义 DB 的全部可调选项（容量、背压、compaction、P1 优化开关）。
//
// 设计要点:
//   - 所有性能优化开关默认关闭，关闭时行为与改造前逐字节一致（可 A/B 对照）。
//   - 库本身不读环境变量；环境变量注入只发生在 benchmarks/p1_tuning.h：
//     LSM_P1=1 一键全开；单项覆盖见各开关注释（LSM_WAL_SPIN_NS 等）。
//   - Options 按值拷贝进 DB（DB::opt_），构造后严格只读（库内也不改写）；
//     observed_write_read_ratio 由 DB 在挑 compaction 前算到局部副本上传给策略。
// 性能相关: memtable/背压/线程数决定写吞吐；block cache/bloom 决定读放大。
// 注意事项: 部分选项在 DB 构造时校验（阈值关系、2 的幂等），非法值抛
//           std::invalid_argument。字段单位见逐项注释。
// ============================================================================
#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include "lsm/compaction_filter.h"
#include "lsm/compression.h"
#include "lsm/logger.h"

namespace lsm {

    // D.3 后台错误回调：flush/compaction 失败（含重试冷却触发）时通知调用方。
    // 参数: 失败状态。契约: 回调内禁止再入 DB 写接口（Put/Delete/Write/Flush/
    //   Compact），否则可能死锁；只读 Get/GetStats 安全。回调须自身线程安全。
    // WR-D6: 普通后台维护 I/O 错误/异常现在同时置粘滞 bg_error_ 拒写态——
    //   新写被拒（"background maintenance failed; reopen for recovery"），
    //   已确认写仍在 WAL，重开可恢复；前台 Flush 成功排空全部积压或前台
    //   Compact 成功清除冻结（瞬时故障恢复通道）。回调仅作观测通知，
    //   置位/清除由库内部完成，回调本身不改变保护逻辑。
    //   与 commit_state_uncertain 衔接：提交状态不确定时库已独立进入拒写
    //   保护态（superversion_publish_failed_），两套保护互不替代。
    using BackgroundErrorCallback = std::function<void(const class Status&)>;

    // Leveled：层间有序、无重叠，读放大低、写放大高。
    // SizeTiered：同层允许重叠，只合并本层文件再晋升，写放大低。
    // Hybrid：写密集时对年轻层走 tiered，读密集或深层走 leveled
    // （Amethyst 式的 segment 级策略选择，而不是全局静态 leveled）。
    enum class CompactionStyle : uint8_t {
        kLeveled = 0,     // 分层归并：层内无重叠，Get 可二分；写放大高
        kSizeTiered = 1,  // 大小分层：同尺寸文件攒够 fanout 个合并晋升；写放大低
        kHybrid = 2       // 混合：年轻层按读写比动态选 tiered/leveled，深层恒 leveled
    };

    // kSkipList：指针跳跃表，O(log n) 插入。
    // kAppendOnlySimd：arena 追加记录 + 分段排序，点查走无分支二分和 SIMD 键比较。
    enum class MemTableType : uint8_t {
        kSkipList = 0,        // 分片跳表：Add 自带分片锁，可并发写（默认）
        kAppendOnlySimd = 1   // 追加式平表：Add 非线程安全，DB 用 memtable_mu_ 串行
    };

    // kStandardBloom：建表时固定 bits-per-key。
    // kAdaptiveBloom：按观测假阳性率在运行期调整后续表的 bits-per-key，并按层倾斜。
    // kLearnedBloom：在 Bloom 前加精确前缀模型（无假阴性），再配合自适应位宽。
    enum class FilterKind : uint8_t {
        kStandardBloom = 0,   // 固定位宽 Bloom，Tune 为空操作（默认）
        kAdaptiveBloom = 1,   // 自适应位宽：按假阳性窗口 ±1 bit，按层倾斜（L0 减 2，深层加 min(level,3)）
        kLearnedBloom = 2     // 自适应位宽 + 精确前缀模型包装（前缀命中无假阴性）
    };

    // WAL 恢复策略：决定打开数据库时如何处理 WAL 尾部半写记录与中部损坏。
    // 默认 kTolerateCorruptedTail，与既有行为逐字节一致（可 A/B 对照）。
    enum class WalRecoveryMode : uint8_t {
        kTolerateCorruptedTail = 0,  // 尾部半写截断后继续；中部 CRC/格式损坏报 Corruption（默认）
        kAbsoluteConsistency = 1,    // 绝对一致：尾部半写也报 Corruption，不截断、拒绝打开
        kPointInTime = 2             // 时间点恢复：遇任何损坏停在最后一个完整记录处，
                                     // 截断文件并丢弃更晚的 WAL 代际，返回已恢复序列号供上游续传
    };

    // MANIFEST 恢复策略：决定打开数据库时如何处理 MANIFEST 尾部半写记录。
    // 默认 kStrict，与既有行为逐字节一致（任何截断都拒开，可 A/B 对照）。
    // 与 WAL 不同：MANIFEST 是元数据命脉，修复动作必须先备份原始字节再动文件。
    enum class ManifestRecoveryMode : uint8_t {
        kStrict = 0,        // 任何尾部半写报 Corruption，拒绝打开，绝不改文件（默认=现行为）
        kTruncateTail = 1   // 尾部半写：先全量备份原始字节到 MANIFEST-<n>.corrupt-bak
                            //（备份失败拒绝修复），再截断到最后完整记录继续恢复；
                            // 中部损坏（CRC 不符/解码失败）仍报错，绝不静默丢弃
    };

    // 全部字段为普通值类型：构造 DB 时整体拷贝，之后用户侧只读。
    // 库内不改写 DB 持有的副本任何字段（observed_write_read_ratio 只在
    // CompactLocked 的局部副本上刷新，见该字段注释）。
    struct Options {
        // 数据库目录。默认 "./lsm_db"。LOCK/WAL/SST/MANIFEST 都放这里。
        std::string db_path = "./lsm_db";
        // memtable 字节预算（字节）。默认 64MiB；达到即触发轮转。越大写放大越低、
        // 恢复重放越久。也参与 memtable_shards=0 时的分片数自适应（封顶 16 片，
        // 16MiB 与 64MiB 都是 16 片，分片数不变）。
        // 写性能关键：小 memtable → flush 过频 → L0 堆积触发背压。
        // 2026-12-05 本机持续写 A/B（2 线程，sync=off，其余默认）：
        //   16MiB  4KiB 380MB/s（slowdown 127）、64KiB 403MB/s（stop 7 / slowdown 340）
        //   32MiB  4KiB 395MB/s、64KiB 470MB/s，增益不够
        //   64MiB  4KiB 574MB/s（slowdown 5）、64KiB 879MB/s（stop 0 / slowdown 0）
        // 同期否掉：flush_threads=2、hybrid/tiered、SST 16MiB、后台限速 400MB/s、
        // stop 阈值改回 4（64KiB 从 879 掉到 610，停写次数上升）。
        // 内存上界：活跃表 64MiB + 最多 immutable_stop_threshold(8) 张冻结表。
        // 不要再叠 4 路并行 flush——历史上 64MiB + 并行 flush 的长稳 RSS 会涨。
        size_t      memtable_bytes = 64ull * 1024 * 1024;
        // memtable 条数上限（条）。默认 400000，与 64MiB 预算成比例
        //（旧 100000 配 16MiB）。小值场景按条数先轮转；若不跟着放大，
        // 字节预算放到 64MiB 也用不满。与字节预算任一达到即轮转。
        // 活跃 memtable 目标条数（达到即冻结）。默认 40 万 ≈ 与 memtable_bytes
        // 64MB 自洽（每条实际内存约 157 字节：节点头 16 + 跳表指针 ~96 +
        // key/value；40 万 × 157 ≈ 63MB）。调大（如 80 万）可提升写吞吐
        // （flush 次数减少），但活跃 memtable 实际内存涨到 ~125MB，immutable
        // 堆积峰值可达 ~500MB——嵌入式/内存受限场景请改用 memtable_bytes
        // 限制（如 4-8MB）并保持本值较小。
        size_t      memtable_entries = 400000;
        // Bloom 初始位宽（bit/key）。默认 10 ≈ 1% 假阳性率。越大读放大越低、
        // 过滤器内存越高。自适应策略以此为调参起点。
        int         bloom_bits_per_key = 10;
        // 索引项间隔（条/项）。默认 16。当前实现每个数据块固定生成一条索引项，
        // 本字段暂未被建表路径消费，保留作后续稀疏索引扩展位。
        int         index_interval = 16;
        // L0 文件数达到该值即触发 compaction（个）。默认 4。越小归并越勤、
        // 写放大越高；越大 L0 重叠文件越多、点查越慢。也用作 tiered fanout 上限参考。
        int         level0_trigger = 4;
        // C3：L0→L1 归并的「最老 N 个」选取窗口（个）。0 = 关闭（全量 L0，
        // 既有行为）。>0 且 L0 文件数超过该值时，按每文件末序号（MANIFEST
        // tag6）取最老 N 个连续段下推，其余较新文件留在 L0——降低单轮归并
        // 体量。正确性前提：留下文件的数据必须整体新于选中段（按末序号判定，
        // 任一文件缺末序号则回退全量）；输出文件号最新，读序新→旧不被破坏。
        int         l0_compaction_oldest_n = 0;
        // 最大层数（层）。默认 7（L0..L6）。决定 Version 的层数组大小。
        int         max_levels = 7;
        // 每批 WAL 是否要求持久化。默认 false（基准口径，靠 OS 页缓存，掉电可能丢尾批）。
        // true 且下面两个预算都为 0：每批返回前 fdatasync/FlushFileBuffers。
        // 单线程吞吐约为 batch_size / 一次落盘延迟（这块盘约 2.5ms，batch=4 时约 1600 ops/s）。
        // true 且 wal_sync_interval_us 或 wal_bytes_per_sync 非 0：默认写入在进入内核后
        // 即可返回，后台把当前 WAL 段封口并刷盘，新的追加写到下一段。进程崩溃不丢
        // 已返回的写；掉电最多丢掉尚未刷完的那一段。sync_wal=false 时忽略这两个预算——
        // 后台刷盘不会让「不要求落盘」的路径更快，只会和追加抢文件。
        // ★ 预算只放宽本全局默认口径：WriteOptions.sync=true 的显式按批要求
        //   在预算模式下仍然返回前 fsync，绝不被静默降级（B.2 契约）。
        bool        sync_wal = false;
        // 后台 WAL 刷盘间隔（微秒）。0 = 关闭（严格每批 fsync）。与 sync_wal 配合，见上。
        // 默认 10000（10ms 预算刷盘）：sync_wal=true 时写者只把字节排空进内核即返回，
        // 后台按本间隔封口 fsync。实测（2026-12-05，docs/Options默认值调优盘点.md）：
        // 严格模式（0）被本机 fsync p50≈2.3ms 钉死在 ~1100 ops/s；预算 10ms 达
        // ~58600 ops/s（50×），p50 从 4.9ms 降到 17µs。掉电窗口≈10ms（进程崩溃
        // 不丢已返回写；显式 WriteOptions.sync=true 仍返回前 fsync，B.2 契约不变）。
        // 需要严格每批落盘语义（如故障注入/精确构造 WAL 尾部）显式置 0。
        uint32_t    wal_sync_interval_us = 10000;
        // 未刷盘字节达到该值时后台立即刷盘（每次提交后即评估，不等时间片）。
        // 0 = 不按字节触发。
        size_t      wal_bytes_per_sync = 0;
        // 多个写者同时要求落盘时，leader 在刷盘前最多再等这么多微秒，把并发写并进同一次 fsync。
        // 队列里已经有别的写者，或当前只有一个写者时，不等待。0 = 关闭。默认 200。
        // 自适应聚批：按 1µs 片轮询队列，连续 ≈2µs 无新增即提前带队（停增即止），
        // 稀疏并发下不再白付全额窗口；高并发下聚批效果不变。
        uint32_t    wal_group_commit_us = 200;
        // CAS leader 路径的聚批窗口（微秒）：leader 拿权后微自旋等更多写者入队，
        // 批大 → 刷盘/交接次数少。0=关（默认，就绪即刷）。仅基准/实验用，
        // 生产默认关（写者延迟换吞吐的权衡）。
        uint32_t    wal_cas_batch_us = 0;
        // WAL MANIFEST durable-boundary ready-prefix 最大聚批数。1 = 关闭 Metadata
        // Group Commit（默认保守策略）；>1 时 worker 只合并当前已 ready 的同代际
        // 连续 ordinal 前缀，不等待未来 descriptor。最大值受内部 descriptor 队列
        // 容量限制；必须经 strict WAL 端到端 A/B 验证后再调整，不能只凭 Sync 摊薄率启用。
        size_t      wal_manifest_max_batch_descriptors = 1;
        // 实验性 MANIFEST ready-prefix 等待窗口（微秒）。仅当同一 generation 已有
        // 其他 descriptor 处于 reserved/queued 状态时等待；单写者不额外等待。
        // 0 = 关闭；最大 5000µs。默认 0，必须通过 strict A/B 与 P99 验收后再考虑启用。
        uint32_t    wal_manifest_batch_wait_us = 0;
        // 实验性自适应 CAS 聚批：仅当当前已准入 WAL 写者数超过硬件并发数时，
        // 才执行上面的聚批窗口；单个显式 sync 写请求不额外等待。
        // 默认 false，完全保留 wal_cas_batch_us 的旧语义；需用 A/B 证明后再考虑启用。
        bool        wal_cas_batch_adaptive = false;
        // WAL 预分配粒度（字节），不改变逻辑文件长度。降低每次 fsync 的盘区分配成本。
        // 0 = 关闭。默认 1MiB。
        size_t      wal_preallocate_bytes = 1u << 20;
        // WAL 恢复策略。默认 kTolerateCorruptedTail（既有行为：尾部半写截断、
        // 中部损坏报错）。kAbsoluteConsistency 适合绝不容忍任何尾部残缺的严格场景；
        // kPointInTime 适合"恢复到某个一致点、丢弃其后数据"的运维抢救场景。
        // 语义详见 WalRecoveryMode 枚举注释与 wal.cpp Recover 实现。
        WalRecoveryMode wal_recovery_mode = WalRecoveryMode::kTolerateCorruptedTail;
        // MANIFEST 恢复策略。默认 kStrict（既有行为：任何尾部半写都拒绝打开）。
        // kTruncateTail 适合运维抢救：崩溃留下 MANIFEST 尾部半写时，备份后截断恢复服务。
        // 语义详见 ManifestRecoveryMode 枚举注释与 version_set.cpp Recover 实现。
        ManifestRecoveryMode manifest_recovery_mode = ManifestRecoveryMode::kStrict;
        // WAL-D2: legacy 库（MANIFEST 无 WAL tracking 标记）显式迁移开关。
        // 默认 false：普通读写 Open 检测到 legacy WAL 数据时 fail-closed 拒开，
        // 绝不隐式改变恢复协议语义；必须显式调用 DB::MigrateLegacyWalTracking
        //（内部置本开关）完成一次性迁移：重放 legacy WAL → 事务提交 tracking
        // 标记与 legacy cutoff → 新建 tracked 代际。迁移后本开关不再需要。
        // 只读打开（OpenReadOnly）不受本开关限制：零文件改动，保留 legacy
        // 重放能力用于抢救读取。全新空库首次打开自动启用 tracking，不算 legacy。
        bool        migrate_legacy_wal_tracking = false;
        // 是否为 SST 构建 Bloom filter。默认 true；关闭省建表 CPU 与内存，
        // 但点查需真读数据块，读放大显著上升。
        bool        use_bloom = true;
        // 后台循环轮询/失败重试间隔（毫秒）。默认 50，必须 > 0（构造校验）。
        // 越小后台响应越快、空转 CPU 越高。
        int         bg_interval_ms = 50;
        // 数据块前缀压缩的重启点间隔（条）。默认 16。越小块内二分越快、
        // 压缩率越低；越大省空间但解码需从重启点顺序还原。
        size_t      block_restart_interval = 16;

        // 数据块目标大小（字节）。默认 4096。块是读 I/O 与缓存的最小单位：
        // 越大顺序扫描越省 I/O 次数，点查读放大越高。
        size_t      block_size = 4096;
        // block cache 总容量（字节）。默认 256MiB，按分片均分。命中率直接决定
        // 读延迟；容量为 0 时每次读都下盘。
        // 调参依据: A/B 实测（vs RocksDB v9.11.2，8线程×20万ops×64B）显示
        //   64MiB 时读吞吐 931k ops/s（0.37×RocksDB）、读 p99=104µs；
        //   256MiB 时读吞吐 1790k ops/s（0.73×RocksDB）、读 p99=19µs。
        //   读 p99 改善 5.9×，读吞吐提升 92%。
        size_t      block_cache_capacity = 256ull * 1024 * 1024;
        // cache 分片位数：2^bits 个 LRU 分片。默认 8（256 片），降低多线程下
        // 的 LRU 锁争用。0 = 单片。
        // 调参依据: A/B 实测 8 线程并发读时，4 片（16 shard）锁争用导致 p99
        //   尖峰；8 片（256 shard）下锁争用消除。
        int         block_cache_shard_bits = 8;

        // 是否对 SST 文件使用 mmap 读取（内存映射）。默认 true。
        // mmap 优势: OS page cache 自动管理，访问是用户态内存操作无系统调用，
        //   多次读同一块无 pread/ReadFile 系统调用开销。compaction 产生新文件后
        //   OS page cache 仍可辅助二级缓存。
        // 跨平台: Windows 用 CreateFileMapping+MapViewOfFile，Linux/POSIX 用 mmap。
        // 禁用(false)时回退到 pread(Linux)/ReadFile(Windows)。
        bool        use_mmap_reads = true;
        // 是否对 SST 文件使用 Direct I/O 读取（绕过 OS page cache）。默认 false。
        // 适用: 一次性大范围扫描（compaction 大文件归并）避免污染 OS page cache。
        // 与 use_mmap_reads 互斥：两者同时为 true 时 mmap 优先（mmap 语义即用 page cache）。
        // 读按扇区对齐（4096），对齐失败静默回退 pread/ReadFile。
        // 跨平台: Windows FILE_FLAG_NO_BUFFERING，Linux O_DIRECT。
        bool        use_direct_io_reads = false;

        // 单个 SST 目标大小上限（字节）。默认 2MiB；compaction 输出按它切分。
        // 越小文件越多、元数据越大；越大单文件归并 I/O 越重。
        size_t      max_file_size = 2ull * 1024 * 1024;
        // L1 容量目标（字节）。默认 64MiB；逐层乘 multiplier 得各层预算，
        // leveled 按 层实际字节/预算 的 score 挑归并。
        size_t      max_bytes_for_level_base = 64ull * 1024 * 1024;
        // 层容量放大倍数。默认 10.0：L(n) 预算 = base × 10^(n-1)。
        // 越大层数越少、写放大越高、读放大越低。
        double      max_bytes_for_level_multiplier = 10.0;

        // 背压 slowdown 阈值（个 immutable）。默认 0 = 关闭 slowdown 档。
        // 依据（2026-12-09 实测，100000 条小 memtable 8 线程）：slowdown 短睡
        // （L0 堆积时睡 3-5ms）对 L0 堆积无效——compaction 消化一轮需 0.5-1s，
        // 睡几毫秒追不上，纯空耗写者（794 次短睡 ≈ 2.4s，占写阶段 79%）。
        // 关闭后写 +34%（525k→703k）、读 +10%（2030k→2240k）——写快让 compaction
        // 在写后获得下沉 L0 的窗口，读阶段反而更干净。stop 档（真正的容量
        // 背压，immutable 阻塞等 flush 腾位）不受影响，继续承担背压职责。
        size_t      immutable_slowdown_threshold = 0;
        // 背压 stop 阈值（个 immutable）。默认 8：队列长度 ≥ 该值时写者阻塞等待
        // flush 腾位（memtable_cv_ 即时唤醒）。必须 ≥ slowdown 且 > 0（构造校验）。
        // 4→8 依据（2026-12-05 实测，docs/DownForce决策与写放大治理实测.md）：
        // 16MiB memtable 下 stop=4 遇瞬时 I/O 抖动触发 287 次停写（慢轮 131k
        // ops/s）；stop=8 五轮 stops 0-24、无慢轮（中位 398k vs 396k，方差
        // 131-453k → 366-408k）。小 memtable（4MiB）下 8 与 4 打平，无副作用。
        // 内存代价上界：最多 immutable_stop_threshold 张冻结表 × memtable_bytes
        //（默认 8 × 64MiB）。stop 改回 4 会在 64MiB 表上重新把 64KiB 持续写
        // 从约 879MB/s 打到 610MB/s，故保持 8。
        size_t      immutable_stop_threshold = 8;
        // 全局 memtable 内存预算（字节）：所有 immutable 冻结表的总字节达到该值时，
        // 写路径 stop 停等 flush（与 immutable_stop_threshold 数量档并行，先到先触发）。
        // 0 = 不限（仅按数量档背压）。默认 0（保持既有行为）。
        // 用途: 生产环境兜底防 OOM——多实例/大 memtable 下按字节硬上限约束内存。
        size_t      write_buffer_size = 0;
        // slowdown 档的短睡时长（毫秒）。默认 1。compaction backlog 触发的减速
        // 也用它。越大限流越狠、写延迟越高。
        uint32_t    write_slowdown_delay_ms = 1;
        // 是否采集写路径分段耗时与 WAL 内部统计。默认 false：
        // 关闭时跳过 steady_clock 取时和阶段计数更新，生产路径不承担测量插桩成本。
        // 诊断工具/压测可显式开启；插桩的实际开销必须通过测量开销专项基准量化，
        // 不得把 diagnostics=1 的结果作为正式发布 A/B 吞吐结论。
        bool        collect_write_path_stats = false;
        // 高频测量采样间隔：0=只记录 eligible 次数、不读时钟；1=全采样；
        // N=每个生产者槽位独立按 N 个 eligible 调用采 1 个。默认 64。
        // 多线程 sampled 数是各槽位实际样本之和，不保证等于 floor(全局 eligible/N)；
        // eligible 总数仍准确累计，观察采样率必须使用实际 sampled/eligible。
        // 阶段外推仅在采样启用、样本分母非零、计数未溢出且采样配置一致时可用。
        uint32_t    write_path_stats_sample_every = 64;

        // --- compaction 策略（默认 leveled，与既有行为一致） ---
        // 策略选择。默认 kLeveled。决定 PickCompaction 的选文件规则与
        // 各层是否允许 key range 重叠（读路径按实际布局而非本配置扫描）。
        CompactionStyle compaction_style = CompactionStyle::kLeveled;
        // tiered 同尺寸组的合并扇出（个）。默认 4，必须 ≥ 2（构造校验）。
        // 攒够 fanout 个相近大小的文件才合并晋升；越大写放大越低、空间放大越高。
        int         tiered_fanout = 4;
        // puts/gets >= 该比值时，hybrid 的年轻层改走 tiered。默认 4.0。
        double      hybrid_write_heavy_ratio = 4.0;
        // 层号 >= 该值时 hybrid 始终 leveled，保证深层无重叠。默认 2，须 ≥ 1（构造校验）。
        int         hybrid_leveled_from = 2;
        // C5：hybrid 读写比观测短窗口（操作数）。0 = 关闭（用全生命周期累计比，
        // 既有行为）。>0 时只用最近 N 次 put/get 的增量算比值——负载从写转读
        // （或反之）时策略能及时切换，不被历史累计拖住。窗口样本不足（<64）
        // 时回退累计比，防噪声抖动。
        uint64_t    hybrid_ratio_window = 0;
        // C5：单个 WAL 代际的字节上限（字节）。达到即随下次写入触发轮转，
        // 与 memtable 阈值取或——限制崩溃重放体量与单文件无限增长。
        // 0 = 关闭（仅按 memtable 阈值轮转）。默认 64MiB。
        size_t      max_wal_bytes = 64ull * 1024 * 1024;
        // 由 DB 在挑选 compaction 前写入（puts/gets，gets 为 0 时按 1 算），
        // 用户无需设置。库内只在 CompactLocked 的栈上局部副本上刷新后传给
        // PickCompaction，绝不写 DB::opt_ 本体——flush 线程会在另一把锁下
        // 整拷 opt_，回填共享副本会构成数据竞争（Linux TSan 实测后改为局部副本）。
        double      observed_write_read_ratio = 0.0;
        // 由 DB 在栈上副本里置位，用户保持 false。上一轮 intra-L0 没有减少
        // L0 文件数时置 true，本轮改走全量 L0→L1，避免原地重写同样多的文件。
        bool        disable_intra_l0 = false;

        // --- 后台调度 ---
        // flush 构建可并行（纯计算+独立文件 I/O），提交仍按 immutable 队列
        // 顺序串行（MANIFEST 顺序性）。compaction 池与 flush 池分离，使归并
        // I/O 与前台 flush 重叠。
        // flush 池线程数（个）。默认 1，须 ≥ 1（构造校验）。> 1 才可能启用
        // parallel_flush_builders 的并行构建；提交仍串行。并行构建加快 flush
        // 消化但增加句柄/内存峰值（长稳资源趋势偏高），默认串行保稳健；
        // 写密集且资源充裕可经 LSM_PAR_FLUSH 调到 2~4（docs/写性能逼近物理上限-分析.md）。
        // 开关：LSM_PAR_FLUSH=1 回退串行；LSM_P1=1 置 4。
        int         flush_threads = 1;
        // 计划 C.2：后台 SST 写限速（字节/秒）。0 = 不限速（默认，既有行为）。
        // 只限制 flush/compaction 的 TableBuilder 块落盘速率，绝不进 WAL
        // 前台路径。用途：防后台归并打满磁盘带宽、挤压前台读写尾延迟
        //（对标 RocksDB RateLimiter）。运行期可经 DB::SetBackgroundWriteRate 调整。
        // 开关：LSM_BG_RATE=<bytes/s>（基准）。
        uint64_t    background_write_rate = 0;
        // C.5: 数据块压缩类型。默认 kNone（不压缩，与既有行为逐字节一致）。
        // kLZ4 = LZ4 压缩（年轻层可选，速度快）；kZstd = Zstd 压缩（压缩率高）。
        // 压缩只在 flush/compaction 建表时对数据块体执行，不进 WAL 前台路径。
        // 压缩不获利（输出 >= 原始）时自动回退不压缩（trailer[0]=0），不浪费空间。
        // 库缺失时回退不压缩并日志告知（LZ4 有内置兼容实现始终可用；Zstd 需外部库）。
        CompressionType compression = CompressionType::kNone;
        // C.5: 最底层（Lmax）压缩类型。默认 kNone（与 compression 一致回退）。
        // 设为 kZstd 可让底层用更高压缩率省空间（年轻层用 LZ4 保吞吐、底层
        // 用 Zstd 省空间的分层策略，对标 RocksDB bottommost_compression）。
        // 0 = 跟随 compression 字段。
        CompressionType bottommost_compression = CompressionType::kNone;
        // C.5: 是否对最底层单独应用 bottommost_compression。false = 全部层用
        // compression 统一配置（简单场景）；true = 最底层用 bottommost_compression，
        // 其余层用 compression（分层策略）。默认 false（与既有行为一致）。
        bool        use_bottommost_compression = false;
        // C.1：同一轮 compaction 允许并行执行的任务数上限（个）。默认 1 =
        // 严格串行（既有行为，可回退）。>1 且 compaction_threads>1 时，策略
        // 返回的多个文件集互不相交任务在池内并行归并（Run 阶段锁外），
        // MANIFEST 提交仍串行（LogAndApply 内部 mu_）。in-flight 文件占用
        // 标记防跨轮重复选择；前台 Compact 排空与后台并行工单互斥。
        // 开关：LSM_COMPACT_PARALLEL=<n>（基准）。
        int         max_parallel_compactions = 1;
        // compaction 池线程数（个）。默认 1，须 ≥ 1（构造校验）。
        // max_parallel_compactions>1 时本值决定真实并行度（建议两者一致）。
        int         compaction_threads = 1;
        // Subcompaction: 单个 compaction 任务内部按 key 范围分段并行归并。
        // 默认 1 = 不分段（既有行为）。>1 时 SyncCompactionIO::Run 把输入 key
        // 范围分成 N 段，每段独立归并+建表，用线程池并行执行。
        // 适用场景: 大 compaction（L0→L1 全量归并）减少持续时间，降低读 I/O 竞争。
        // 跨平台: Windows/Linux 均用 std::thread 并行。
        int         subcompaction_threads = 1;
        // compaction 排队（含正在执行）达到该值时，写路径额外减速。默认 2，
        // 须 > 0（构造校验）。防归并积压导致层数/文件数失控。
        size_t      max_compaction_backlog = 2;
        // compaction 读阶段启用有界 read-ahead：按 32 块窗口预取，单轮私有
        // 缓冲总预算 16MiB；预算外块由 Iterator 同步读取。当前预取在归并前完成，
        // 尚未实现与归并并发的生产者/消费者重叠。默认 true；false 走纯同步读取。
        bool        pipelined_compaction_io = true;
        // Compaction Filter：compaction 时对每个 user key 的最新版本做丢弃/保留
        // 裁决（TTL 过期、敏感数据清除、逻辑删除下沉等）。默认空 = 不过滤。
        // shared_ptr 共享，实现须无状态、线程安全（compaction 可多线程并发调用）。
        std::shared_ptr<CompactionFilter> compaction_filter;

        // --- 阶段 4：compaction 归并效率（默认开启；关闭时与改造前逐字节一致） ---
        // 开启后归并主循环用 min-heap 做 k 路选择（O(log k) 取代 O(k) 线性扫描），
        // 并用 Slice 比较 user key 变化、复用 last_user_key 缓冲，消除每记录一次
        // ToString() 堆分配。堆的平局取小下标，与原线性扫描严格 <0 的选择顺序完全
        // 一致，故输出 SST 逐字节相同（tests/test_p1 有 false/true 字节一致守护）。
        // 比较器直接读迭代器 live key（被弹出的迭代器已离开堆，Next() 不会改动
        // 堆内成员的 key），无需快照拷贝。
        // 默认 true：1h/600s soak 实证线性路径在 L0 堆积（k 达数千）时每记录
        // O(k) 扫描使单轮归并近乎跑不完，compaction 停摆、文件数线性失控；
        // 堆路径输出逐字节一致，故转默认开。LSM_HEAP_MERGE=0 可显式关做 A/B 回退。
        bool        compaction_heap_merge = true;

        // --- memtable / 过滤器 ---
        // memtable 实现类型。默认 kSkipList（分片写无锁竞争，实测 memtable_lock 恒 0）。
        MemTableType memtable_type = MemTableType::kSkipList;
        // 过滤器实现类型。默认 kStandardBloom（固定位宽，Tune 空操作）。
        FilterKind  filter_kind = FilterKind::kStandardBloom;
        // 自适应 Bloom 的目标假阳性率。默认 0.01（1%）。观测 fpr > 1.5×目标则 +1 bit；
        // 负样本 ≥ 256 且 fpr < 目标/4 则 −1 bit（见 AdaptiveBloomPolicy::Tune）。
        double      bloom_target_fpr = 0.01;
        // 自适应位宽下限（bit/key）。默认 4，须 ≥ 1（构造校验）。防止调参把过滤器削没。
        int         bloom_bits_min = 4;
        // 自适应位宽上限（bit/key）。默认 16，须 ≥ min 且 ≤ 30（构造校验）。封顶内存开销。
        int         bloom_bits_max = 16;

        // 跳表分片数（个）。0 表示按 memtable 字节预算自适应
        //（预算/512KiB 向上取 2 的幂，封顶 16，见 ComputeOptimalShards），
        // 不再卡在 hardware_concurrency 上——分片锁是互斥的，片数少于写线程
        // 时插入会串行。非 0 时必须是 2 的幂，DB 构造时校验。
        int memtable_shards = 0;

        // --- MANIFEST 治理 ---
        // MANIFEST 是只追加的 VersionEdit 日志，长期运行会无限增长，
        // Recover 需要整文件读入并逐条解码，启动耗时随之线性上升。
        // 追加记录数或字节数达到任一阈值时，重写一份"当前全量状态"快照，
        // 原子切换 CURRENT 后删除旧 MANIFEST。0 表示关闭该维度的触发。
        // 追加记录数阈值（条）。默认 1024；达到即重写 MANIFEST 快照。0 = 关闭本维度。
        uint64_t    manifest_compaction_records = 1024;
        // 追加字节数阈值（字节）。默认 1MiB；达到即重写 MANIFEST 快照。0 = 关闭本维度。
        uint64_t    manifest_compaction_bytes = 1ull * 1024 * 1024;
        // 文件号预留批量：一次 MANIFEST 追加换取多少个连续文件号。默认 256。
        // 越大则 MANIFEST 写入越稀疏，代价是崩溃后号段出现空洞（无害）。0 按 1 处理。
        uint64_t    file_number_reservation_size = 256;

        // --- P1 写路径优化及其可调参数 ---
        // 注意：其中多个优化机制已成为当前 Options 的默认开启值（见字段注释）。
        // LSM_P1=0/未设置表示“不覆盖库默认值”，不能解释成“关闭全部 P1 机制”。

        // P1-2。WAL 组提交等待：> 0 时写者先自旋这么多纳秒，再 park 到
        // C++20 atomic::wait（Windows WaitOnAddress / Linux futex）。
        // 等待期间不持有组提交锁，消除「唤醒后重新抢锁」的护航队列。
        // 0 = 沿用 condition_variable 路径。建议 8000~20000（8~20µs）。
        // 默认 12000（spin 路径）：实测大 memtable 下 cv 路径护航队列使
        // WAL 队列等待达 77µs/op、写吞吐被钉死；spin 路径降到 ~4µs/op，
        // 配合大 memtable 写吞吐提升约 3.6×（docs/写性能逼近物理上限-分析.md）。
        // 注意：spin 路径的跟随者不抢 leader 位，故 WAL 需要「队列排空才返回」
        // 的滞留防护；cv 路径禁止该防护（会毁掉批聚合），详见 wal.cpp。
        // 开关：LSM_WAL_SPIN_NS=<ns>（置 0 回退 cv 路径）；LSM_P1=1 置 12000。
        uint32_t    wal_spin_ns = 12000;

        // P1-3。WAL 记录就地编码进批缓冲，省掉 payload/record/批拼接三次堆分配
        // 与三次全量 memcpy。产出的 WAL 字节与关闭时完全相同。
        // 默认 true（就地编码，纯收益无副作用）。开关：LSM_WAL_DIRECT=0 回退。
        bool        wal_direct_encode = true;

        // P1-5。背压快路径：用原子镜像读 immutable 队列长度、compaction 排队数与
        // commit 状态，无背压时完全不抢 memtable_mu_ / VersionSet::mu_ /
        // 线程池 mu_。仅在确实需要减速或停写时才回落到加锁慢路径。
        // 默认 true（无锁快路径，纯收益）。开关：LSM_LOCKFREE_BP=0 回退。
        bool        lock_free_backpressure = true;

        // WAL 无锁 CAS leader 组提交：写者锁外编码 + 无锁入队 + CAS 竞争 leader
        // 批量 append。默认 true（实测写 +68%/落盘 +149%、读 -8%、混合 +15%）。
        // 开关：LSM_WAL_CAS=0 回退旧 leader/follower。
        bool        wal_cas = true;

        // P1-1。SST/WAL 用户态写缓冲字节数。0 = 关闭（每次 Append 直接下发系统调用）。
        // 开启后小写入先在用户态聚合，攒满或 Sync/Finish 时一次下发。
        // 默认 65536（64KiB）：实测把 WAL 队列等待从 54µs/op 降到 ~3µs/op，
        // 8 线程写吞吐 89k→293k ops/s（3.3×），是逼近物理上限的关键杠杆
        //（docs/写性能逼近物理上限-分析.md）。
        // 语义注意：缓冲使「Append 立即下发系统调用」不再成立——已 Put 数据
        // 在 Sync/攒满前可能滞留用户态缓冲，跨实例只读重放未必立即可见
        //（sync=off 本就掉电丢尾批，跨实例可见性本就不保证）。需要逐条即时
        // 下发语义的场景（故障注入/跨实例只读校验）显式置 0。
        // 严格每批 fsync（sync_wal 且两个预算都为 0）时 DB 仍把本值传 0，避免多一次拷贝。
        // 预算刷盘模式下保留缓冲，每次提交先排空到内核再返回。
        // 开关：LSM_WRITE_BUF=<字节>（置 0 回退）；LSM_P1=1 置 65536。
        size_t      write_buffer_bytes = 65536;

        // P1-6。memtable 切换时把「创建新 WAL + SyncDir」移出 write_mu_ 独占区，
        // 让其它写者不被目录同步阻塞。切换的原子性仍由 memtable_mu_ 保证；
        // 指针替换段仍持 write_mu_ 独占（正确性关键，不可移出）。
        // 默认 true（轮转 I/O 不阻塞写者）。开关：LSM_ASYNC_ROTATE=0 回退。
        bool        async_rotation_io = true;

        // P1-4。flush 并行度：> 1 时允许同时构建多个 immutable 的 SST，
        // 但提交 VersionEdit 仍按队列顺序串行，保证 WAL 代际单调。
        // 默认 1（串行构建）。仅在 flush_threads > 1 时有意义。
        // 开关：LSM_PAR_FLUSH=<n>（同时把 flush_threads 抬到 n）；LSM_P1=1 置 4。
        int         parallel_flush_builders = 1;

        // --- D.1 可观测日志 ---
        // 日志回调（优先）。设置后后台事件（错误/重试/截断/检查点/压缩回退）
        // 经此回调输出；未设回调且 log_path 非空时写文件；两者皆空回退 stderr
        // （保持改造前行为）。热路径零开销——仅事件点调用。回调须线程安全，
        // 内部禁止再入 DB 写接口。默认空（stderr）。
        LoggerCallback logger;
        // 日志文件路径（logger 回调未设时生效）。追加写；空=不写文件。默认空。
        std::string log_path;

        // --- D.3 后台错误回调 ---
        // flush/compaction 失败（含重试冷却触发）时通知调用方。默认空（不通知）。
        // WR-D6: 失败同时置粘滞拒写态（回调仅观测）；恢复=前台 Flush 排空
        // 或前台 Compact 成功，或重开。契约见 BackgroundErrorCallback 注释：
        // 回调内禁止再入 DB 写接口。
        BackgroundErrorCallback background_error_handler;

        // CAS follower 等待 leader 完成时的 CPU 自旋预算（迭代数）。达到预算后 yield。
        // 0 表示不自旋、立即 yield；默认 4000 保持既有行为。仅作为实验/高级调优项，
        // 不能改变 WAL 顺序、完成条件或持久化边界。
        uint32_t    wal_cas_completion_spin_iterations = 4000;
    };

    // 功能: 枚举 → 展示名（统计/日志用）。未知值回落 "leveled"。无状态，可并发。
    inline const char* CompactionStyleName(CompactionStyle style) noexcept {
        switch (style) {
        case CompactionStyle::kSizeTiered: return "size-tiered";
        case CompactionStyle::kHybrid: return "hybrid";
        case CompactionStyle::kLeveled:
        default: return "leveled";
        }
    }

    // 功能: 枚举 → 展示名。未知值回落 "skiplist"。无状态，可并发。
    inline const char* MemTableTypeName(MemTableType type) noexcept {
        switch (type) {
        case MemTableType::kAppendOnlySimd: return "append-only-simd";
        case MemTableType::kSkipList:
        default: return "skiplist";
        }
    }

    // 功能: 枚举 → 展示名。未知值回落 "standard-bloom"。无状态，可并发。
    inline const char* FilterKindName(FilterKind kind) noexcept {
        switch (kind) {
        case FilterKind::kAdaptiveBloom: return "adaptive-bloom";
        case FilterKind::kLearnedBloom: return "learned-bloom";
        case FilterKind::kStandardBloom:
        default: return "standard-bloom";
        }
    }

    // 功能: 枚举 → 展示名。未知值回落 "tolerate-tail"。无状态，可并发。
    inline const char* WalRecoveryModeName(WalRecoveryMode mode) noexcept {
        switch (mode) {
        case WalRecoveryMode::kAbsoluteConsistency: return "absolute-consistency";
        case WalRecoveryMode::kPointInTime: return "point-in-time";
        case WalRecoveryMode::kTolerateCorruptedTail:
        default: return "tolerate-tail";
        }
    }

    // 功能: 枚举 → 展示名。未知值回落 "strict"。无状态，可并发。
    inline const char* ManifestRecoveryModeName(ManifestRecoveryMode mode) noexcept {
        switch (mode) {
        case ManifestRecoveryMode::kTruncateTail: return "truncate-tail";
        case ManifestRecoveryMode::kStrict:
        default: return "strict";
        }
    }

} // namespace lsm
