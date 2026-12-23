# 测量口径与报告解释

本文说明 `collect_write_path_stats`、`DB::GetStats()`、`lsm_soak --profile` 和测量开销基准的统计口径。所有统计均为观测数据，不参与序列号分配、WAL 持久化、MANIFEST 提交、版本发布或事务正确性判断。

## 1. 测量扰动与可复现性

测量会消耗 CPU、缓存带宽、内存、原子操作和调度时间，因此不以“零扰动”为验收目标。可接受的测量系统必须将扰动作为实验条件的一部分：在声明的负载、硬件、构建和采样配置下，扰动应可量化、可重复、可校准，并在预定容差范围内稳定。

- 每次对比固定测量开关、采样间隔、采样分片规则、负载、线程数、测量起止边界和维护阶段。
- 使用同一构建与环境的 disabled / counters-only / low-sampling / full-sampling 对照；采用交错或配对顺序，报告中位数、MAD、CV 和配对差值，不能只报告单次开销百分比。
- 除吞吐外，同时核验写入成功/失败、WAL 批次数与聚合度、Flush/Compaction 任务数、队列积压和延迟分布，识别观测开关是否改变工作负载形态或瓶颈排序。
- 扰动不是通用常数。校准结论仅对其报告的 CPU、内核、编译器、构建类型、文件系统、线程数和负载配置有效；环境变化后应重新校准。
- 稳定的固定偏差仍可能改变系统行为，因此报告同时给出观测开销和行为影响检查。不得以“低扰动”或“扰动稳定”替代对数据正确性、计数完整性和实验重复性的验证。

## 2. 快照一致性

`DB::GetStats()` 中多个 relaxed 原子字段、线程池计数、当前 WAL 指针和层级状态不是通过一个全局锁同时读取的。因此 `Stats::weakly_consistent=true`：它是弱一致观测快照，不是线性化快照，不得用于事务正确性、崩溃持久性或数据一致性判定。短窗口中，submitted/started/completed 等字段可能暂时不满足精确相等关系。

`DB::GetStats(true)` **不会暂停或等待 DB/WAL 工作线程，也不会把整个 `Stats` 对象变成线性化快照**。`Stats::weakly_consistent` 对普通及 true 重载均保持 true，因为 puts/gets/flushes、队列、层级布局、WAL 汇总等字段仍由不同 relaxed 原子或独立互斥区读取。true 重载要求调用方保证不存在并发的 `Record/MarkEligible` 调用；DB 层计时器可在前台 worker 已停止并 join、Flush/Compaction 等维护队列已排空后请求 `SnapshotQuiescent()`。但预算 WAL 刷盘模式还有独立 `SyncLoop` 生产者：只要其 jthread 仍 joinable，WAL 自身的 Duration/Histogram 子字段必须继续保持弱一致，不得因 DB 调用传入 true 而伪标为静止。历史弱一致 fallback 数据同样不能因当前线程暂时空闲而恢复为静止可用。每个字段分别设置自己的 `weakly_consistent` 与 `quiescent_snapshot`，耗时外推还必须检查 `EstimatedTotalNsAvailable()`。WAL 的 `wal_sync_ns`、`wal_sync_calls`、`wal_flush_to_os_ns` 属于聚合 Stats 中的原始标量，没有独立的字段有效性位；预算刷盘 SyncLoop 仍 joinable 时，它们可能在前台 writer join 后继续变化，不能据此计算精确阶段 ns/op 或闭合窗口，测量工具应输出 unavailable 或明确标注弱窗口。调用方不能仅因为某一次普通快照显示 backlog/inflight 为 0，或 submitted/started/completed 恰好相等，就直接请求静止计时快照。推荐边界是：停止并 join 所有前台操作线程，以普通 `GetStats()` 连续观察维护队列、inflight、immutable、pending bytes、oldest age 和提交/开始/完成计数均稳定，再调用 `GetStats(true)`，并复核维护边界仍满足静止条件。静止复核失败时应继续等待。随后，对每个要计算分位数、采样覆盖率或耗时外推的字段，必须单独检查该字段的 `weakly_consistent=false` 和 `quiescent_snapshot=true`；不能用整个 `Stats` 的弱一致标志替代字段级判断。

弱一致快照仍可用于单字段诊断（例如 worker join 后只读取 Put 的单调累计计数），但不得把同一 Stats 对象内不同时间点采集的多个字段组合成严格守恒或静止状态结论。用两个弱一致端点形成的差分属于弱一致窗口，必须标记 `weak_window=1`；不得用于要求严格一致的门槛、采样覆盖率或跨字段守恒断言。对运行期负载门槛，应在实际负载时间边界立即采集并标记快照语义，避免在 worker join 或收尾 Flush 期间完成的后台工作被错算进负载窗口。

相邻快照做窗口差分时，只有 after>=before 才有定义。若 after<before，表示 Reset、代际切换或累计值异常；调用方必须标记 unavailable，不能把差值强制成 0。快照读取之间发生并发时，窗口值存在轻微时间边界误差；应与窗口长度、当前 backlog 和 oldest age 一起判读。

## 2. 延迟直方图

延迟直方图使用固定 64 桶指数边界，内存占用恒定。桶近似覆盖 `[0,1]`、`[2,3]`、`[4,7]`、……、`[2^62,2^63-1]`、`[2^63,UINT64_MAX]` 纳秒。

- `eligible_count`：进入计时点的调用数。
- `count`：真正计时并写入直方图的样本数。
- `sampling_interval`：1 表示全采样，N 表示每个 producer slot 自己的 eligible 序号每 N 次采一个；0 表示关闭桶采样。它不是跨所有线程的全局精确每 N 次，线程退出后 slot 可被新线程复用，因此采样相位属于 slot 而不是线程身份。观测开启且 interval=0 时仍计入 eligible_count，但不读取时钟、不写桶，count 保持 0。
- `ObservedSamplingRatio()`：实际 `count / eligible_count`。只有分母非零、两个计数未饱和且 count<=eligible_count 时才可用于比率判断；eligible=0 表示没有观测机会，应报告 unavailable，不代表 0%。共享 overflow slot 或分配失败后备路径必须另行披露，实际覆盖率不能直接等同于配置的 1/N。
- `total_ns` 使用原子饱和加法；累计值达到 `UINT64_MAX` 后保持上限，并通过 `total_ns_overflow` 明确标记，不允许无声回绕。
- 当区间起点或终点的 `total_ns_overflow=1` 时，无法再从累计值恢复真实窗口差分；报告必须将该窗口耗时标为 unavailable，不能把饱和值解释为精确延迟。
- P50/P95/P99 使用最近秩 `rank=max(1,ceil(p*N/100))`，返回命中桶的下界和上界。它是近似百分位区间，不是精确单点。弱一致快照即使桶计数暂时与 count 相等，也不得把分位数标记为可用；只有生产者停止并 join 后取得的静止快照，或经过有效性检查的静止窗口差分，才能报告 available。`lsm_soak` 周期 GetStats 输出的累计直方图标记 `weak_snapshot=1`，其 P50/P95/P99 必须 unavailable；运行结束后停止并 join 所有 worker，再由 `latency_final` 输出静止态分位数。`lsm_write_path_profile` 对 write/Flush/Flush-build/前台 Compact 直方图先逐桶做窗口差分，再计算 P50/P95/P99；输出桶区间、rank、sampled、eligible 和采样间隔。`total_ns` 饱和不影响独立的桶计数百分位，但会使总耗时差分不可用。

写路径默认 1/64 采样。`write_path_stats_sample_every` 控制选定高频阶段：写延迟直方图、写请求标量计时、WAL 编码、legacy/CAS 聚批等待，以及 Compaction 的 input_read/output_build；各阶段独立维护 eligible 分母和采样序号。Flush/Compaction 整体延迟直方图、Flush 子阶段、Compaction 任务级与提交阶段、WAL 元数据提交等低频阶段在观测开启时全量采集。interval=0 时选定高频阶段只累计 eligible，不读取时钟、不产生时长样本。开销基准的 disabled→1/64 对照衡量整体观测开启成本（包括全量低频阶段计数），1/64→1/1 对照衡量选定高频阶段增加采样密度的增量成本。窗口变化优先用阶段计时器的 calls/total_ns 增量；延迟直方图当前输出的是累计分布，应按同一测量轮次读取，不把累计样本误当作窗口样本。

## 3. 阶段时间与重叠

所有 `DurationSnapshot` 提供 calls、total_ns、max_ns、eligible_calls 及各自的溢出位，并携带采样 interval、producer slot 范围和 mixed interval 状态。估算总耗时只有在采样开启、分子/分母非零且 calls<=eligible、计数未饱和、采样策略未混用、外推值未二次饱和时才可用。累计耗时饱和后 `EstimatedTotalNs()` 只返回上限作为饱和标记；调用方必须同时检查溢出位。soak 的 `*_delta` 是相邻观测窗口累计值的差分，`*_total` 是截至当前采样点的累计值；任一端已溢出时窗口差分标为 unavailable，累计值标为 saturated。

阶段时间不构成可加总的时间分解：
- 父阶段与子阶段采用 inclusive 计时，子阶段包含在父阶段中。
- 并行任务的累计阶段耗时会相加；多个工作线程同时运行时，总和可以大于墙钟窗口时长。
- 流水线 Compaction 的 Prefetch、Iterator 读取、归并与输出可能重叠。

因此属性接口不再输出阶段百分比；禁止把 WAL Append 与 queue/encode/append/Sync 子项、Flush/Compaction 父子阶段或并行任务耗时简单相加以推导总耗时。

## 4. WAL、Flush、Compaction 的阶段定义

**WAL**：DB 侧 Append/AppendBatch 总耗时（inclusive）；组提交互斥锁等待、leader 主动 group-commit 聚批窗口、传统 follower 的 CV 等待、前序编码票号等待、CAS 入队至批次完成等待、编码与 CRC、leader Append I/O、Sync、durable-boundary/segment 元数据提交；同时保留组提交批次数、记录数和批大小直方图。CAS completion wait 会覆盖 leader 的 Append/Sync 时间，group-commit wait 也可能与 follower 等待重叠，均不能相加。`wal_group_commit_wait` 统计 legacy `MaybeGather` 主动聚批窗口；`wal_cas_batch_wait` 统计 CAS leader 配置 `cas_batch_us>0` 时的主动收集窗口。两者互斥于各自 WAL 实例的写入路径配置；CAS batch wait 与 CAS completion wait 也有包含/重叠关系，不得相加。WAL 代际轮转时转存累计值，活跃 WAL 的即时值由 GetStats 合并。Append I/O 只测文件 Append 调用；Sync 计时在部分预算/原地路径包含用户态缓冲 Flush，不能把它解释为纯设备 fsync 时间。

**Flush**：创建/打开 TableBuilder、immutable 遍历与 TableBuilder Add/meta 构建、FinishUnsynced 内容收尾、SyncAndClose 文件同步、SST 目录 SyncDir、TableReader 打开、MANIFEST LogAndApply、immutable 出队及 SuperVersion 发布、旧 WAL 回收。每个计时点对应实际生产路径；并行批量 Flush 的 worker sync 与串行提交均纳入。

**Compaction**：策略规划、任务 Prepare、任务级 Run、执行器归并主段、输入 Iterator/Prefetch 读取、输出 TableBuilder 创建/打开、输出 Add/FinishUnsynced、输出 SST SyncAndClose、提交总段、目录同步、输出 Reader 打开、MANIFEST 提交和旧 SST 回收。输入读取/归并/输出阶段是执行器内部阶段，Run 为任务级 inclusive 计时；三者之间可能重叠。Subcompaction 的并行段按任务累计，不能直接当作墙钟耗时。

## 5. 队列、速率和积压趋势

Flush/Compaction backlog 定义为 queued + running，各任务状态计数分别给出 submitted、started、completed、running。累计 queue_wait_ns 和 run_ns 在窗口中做差；平均排队等待约为窗口 queue_wait_ns 增量除以 started 增量。soak 同时报告 submit/start/complete 每秒速率、backlog 增量、当前最老排队年龄和最老在途年龄。

`run_ns` 是所有工作线程任务运行时间的累计和，并非队列的墙钟耗时。Oldest queue/inflight age 是当前年龄，而不是窗口累计量；队列空时为 0。即使 `collect_write_path_stats=false`，线程池当前 `running` 数仍始终采集，以保持 backlog=queued+running；队列等待/运行累计时间、任务提交/开始速率及 oldest age 则在观测关闭时不采集（显示 0 不代表真实耗时为 0）。

## 6. 量化测量开销

`lsm_bench_metrics_overhead [operations] [repeats]` 是前台 Put-only 的观测开销校准：固定 key/value 负载、关闭逐批 WAL Sync，比较 disabled、hot_path_counters_only（sample_every=0）、1/64 和 1/1 四种模式。key 预构造、线程创建、DB 构造、显式 Flush/Compact、析构和目录清理均在计时区间外；MemTable 阈值按操作数放大，避免不同采样模式的后台轮转节奏污染前台 A/B。计时窗口仅为全部 Put worker 从统一起点到全部完成。每轮结束仍显式 Flush/Compact，并核验 Flush 覆盖；真实后台 Flush/Compaction 子阶段覆盖由 `metrics_integration` 单独验证，不将其采样次数混入 Put-only 基准。输出每轮 elapsed_ms、ns/op、ops/s、write_latency eligible/sampled 以及中位数和相对 disabled 的差值。结果受 OS 调度、CPU 频率和存储状态影响，应看多轮中位数及离散程度，不用单轮值作结论。

`lsm_bench_write_contention [async_ops_per_thread] [repeats] [sync_ops_per_thread]` 是真实 DB 前台写入性能矩阵：分别测量 `sync_wal=0/1` 与 1/2/4/8 写线程，每个组合独立空库重复执行。key 预构造、DB/worker 创建和析构/最终 Flush 在计时外；MemTable 容量固定到足以避免本矩阵触发轮转，因而它测量 WAL+MemTable 前台写吞吐，不代表后台 Flush/Compaction 稳态。每轮输出完整 SHA、编译器/版本、构建类型、硬件线程数、吞吐、写延迟桶百分位、WAL batches/records/avg_batch、采样覆盖和关键阶段估算。至少 5 轮报告中位数及 min/max；sync=0 与 sync=1 是不同持久化契约，禁止把两者混成一个吞吐数字。

## 7. 测试有效性

`metrics_integration` 使用小 memtable 与低 L0 trigger 触发真实后台 Flush/Compaction，并断言后台任务已提交/开始以及 WAL、Flush、Compaction 阶段调用数均大于 0。仅检查 profile 进程退出码不算阶段覆盖证明。


## 8. Profile 构建元数据与观测开销校准

`lsm_write_path_profile` 在启动时输出构建元数据行：完整 Git commit SHA、CMake 检测到的编译器 ID/版本、构建类型、OS 家族、CPU 架构和硬件并发线程数。`lsm_bench_write_contention` 使用相同的 SHA/编译器/构建类型元数据，另外输出 P1 配置档名。该信息用于识别归档结果的构建来源；它不替代 CPU 型号/频率、内核版本、文件系统、存储设备、挂载参数等运行环境记录，这些字段仍需由测量执行环境补充。

`lsm_bench_metrics_overhead` 的模式名 hot_path_counters_only 表示：被 `write_path_stats_sample_every` 控制的高频前台阶段只累计 eligible，不读取时钟、不产生延迟样本；Flush/Compaction 等低频阶段仍按设计全量计时，但它们不在 Put-only 计时窗口内。不要将其误称为全库所有指标均不读时钟。CI 的 Profile/Soak 使用 1/64 作为低扰动诊断档；1/1 全采样只用于受控测量和覆盖测试。


## 9. 请求结果与锁区间

DB 写 API 级指标以一次 `Put/Delete/Merge/WriteBatch` 调用为一个 request：`write_calls`、`write_successes`、`write_failures`，并按 Status 分类统计 NotFound、Corruption、IOError、InvalidArgument、Busy。它与 `puts`（成功批内写入条数）不是同一单位。仅在 `collect_write_path_stats=true` 时采集；关闭观测时这些计数保持 0。Soak 每个窗口报告 request/s、成功/失败增量和错误分类，避免将错误写入从吞吐数字中隐藏。

锁等待与锁持有分开报告。特别是 Compaction 并行执行时会主动释放 `compaction_mu_`；`compaction_lock_hold_ns` 只累计真正持锁区间，`compaction_mutex_wait_ns` 累计初次获取和重锁等待，不再把 worker 并行执行期间的 unlocked 区间算作锁持有时间。Flush 同样分别记录 `flush_mutex_wait_ns` 与 `flush_mutex_hold_ns`。


## 9. 端到端重启验证与环境记录

`lsm_bench_mt` 的重启阶段将正常关闭后的 DB open 时间与逐键校验时间分开输出：`clean_open_ms` 仅包含构造 DB、加载 CURRENT/MANIFEST/SST 等正常打开工作；`verify_ms` 是逐键 Get 校验时间。该场景是 clean restart，不等价于进程崩溃后的 WAL replay，不能用它替代 crash-recovery 基准。

Linux CI 同时归档 `measurement-environment.log`，包含提交 SHA、内核/发行版、CPU 型号与拓扑、编译器/CMake 版本、工作目录文件系统和挂载信息。跨轮比较必须核对这些元数据；硬件或文件系统不一致时，不将吞吐差异直接归因于代码改动。


## 10. 当前 HEAD：观测开销与真实写入 A/B（2026-12-21）

CI Run 50765287870，commit fee4a7b988e7f0e4da713e83ecab91fc723b5359。环境由同一 job 归档：Ubuntu 26.04.1、Linux 7.0.0-1024-azure、AMD EPYC 7763、4 个 online logical CPU、GCC 15.2.0、CMake 4.5.1、ext4。Linux GCC/CTest 与 Linux TSan 均通过；Windows MSVC 按 correctness 分支策略跳过。

### 真实 DB Put-only 吞吐

lsm_bench_write_contention 10000 6 1000，每种配置 6 轮，key 在计时前构造，计时只覆盖并发 Put worker。主列使用 collect_stats=0，单位 ops/s；sync=0 与 sync=1 分开统计：

| WAL 契约 | 写线程 | 中位吞吐 | 轮次 min–max |
|---|---:|---:|---:|
| sync_wal=0 | 1 | 1,920,078 | 1,701,304–1,936,253 |
| sync_wal=0 | 2 | 1,520,013 | 1,396,185–1,569,071 |
| sync_wal=0 | 4 | 1,190,621 | 1,120,473–1,216,455 |
| sync_wal=0 | 8 | 167,632 | 154,453–182,069 |
| sync_wal=1 | 1 | 407,861 | 252,042–429,833 |
| sync_wal=1 | 2 | 336,879 | 272,202–390,458 |
| sync_wal=1 | 4 | 332,458 | 271,245–390,105 |
| sync_wal=1 | 8 | 203,103 | 180,543–205,395 |

4 逻辑 CPU 上 8 写线程的异步吞吐显著低于 1/2/4 线程；这首先指向超额并发/调度与 WAL completion handoff，而不能简单归因于 write_mu_。该负载为 1GB MemTable 的前台 Put-only，不代表持续 Flush/Compaction 稳态。

### 测量扰动

同次 CI 的 Put-only 开销校准中，hot_path_counters_only 相对观测关闭：1 线程 +23.26%，4 线程 +19.89%；1/64 采样分别 +28.90% 和 +26.70%；1/1 全采样分别 +292.98% 和 +109.88%。所以观测关闭的真实 DB 基准是性能验收主结果。阶段计数和 1/64 归因只作为热点定性证据，不把采样模式的绝对耗时直接换算成生产 CPU 成本。

### CAS 聚批窗口 A/B（8 线程端到端）

同次 CI 对 wal_cas_batch_us=0/5/10 各做 3 轮，所有轮次均完成 1,300,000 条数据的 clean-restart 逐键验证。中位数如下：

| CAS 窗口 | 并发纯写吞吐 | 混合读写吞吐 | Clean restart 总耗时 |
|---:|---:|---:|---:|
| 0µs | 209,684 ops/s | 247,201 ops/s | 891.696 ms |
| 5µs | 369,194 ops/s | 245,464 ops/s | 907.917 ms |
| 10µs | 352,484 ops/s | 245,940 ops/s | 927.150 ms |

本次 runner 上 5/10µs 提高纯写阶段吞吐，但混合吞吐没有同步收益，恢复总耗时略有上升。此前同分支其他 CI 曾测得固定窗口明显损害混合吞吐，跨轮结果并不稳定；因此不修改生产默认 0µs，需更多轮次与 Soak 证据。

### Flush 并行配置实验的解释边界

本次所谓 P1 A/B 输出显示 options-default 与 P1 preset 的 WAL 自旋、就地编码、无锁背压、写缓冲、异步轮转、WAL-CAS 数值相同；唯一有效差异是 parallel_flush_builders/flush_threads 从 1/1 变成 4/4。因此旧称“P1 全开 A/B”应视为 Flush 并行度 1 vs 4 的初步 3 轮实验，而非所有 P1 开关的对比。后续实验统一显式比较 Flush builder 1/2/4，至少 5 轮交错，并用 4/8 写线程 Soak 检查后台积压与稳态，不凭这 3 轮结果改变默认值。

bench_mt 的 completion/lock stage 时间是并发线程累计的弱一致 inclusive 统计，可能互相重叠；阶段纳秒/写不能相加当作墙钟耗时，也不能直接以阶段和除以整体 elapsed 推导 CPU 占比。Clean restart 将 DB open 与逐键 Get 校验分开，仍不等价于 crash WAL replay。


## 12. 0b7720fd 实际 A/B 与 Soak 覆盖审计（2026-12-21）

CI Run 50767979539（commit 0b7720fd15b8c29c75871958e19b940520a7219e）：Linux GCC Release 全量构建、CTest、Soak profile、Profile、观测开销、真实写入矩阵、CAS A/B、Flush builder 1/2/4、结构参数 A/B、Soak 命令均返回成功；Linux TSan 构建和并发完整性测试成功；Windows 按 correctness 分支策略跳过。环境：Ubuntu 26.04.1、Linux 7.0.0-1024-azure、AMD EPYC 7763、4 online CPUs、GCC 15.2.0、ext4。

### Flush builder 1/2/4 端到端（5 轮交错）

| builder | 纯写吞吐中位数 | 混合读写吞吐中位数 | 写 P95/P99 中位数 | 混合 P95/P99 中位数 | clean-restart 总耗时中位数 |
|---:|---:|---:|---:|---:|---:|
| 1 | 230,047 ops/s | 249,428 ops/s | 239/271 µs | 179/259 µs | 912.762 ms |
| 2 | 196,161 ops/s | 261,943 ops/s | 245/283 µs | 173/254 µs | 928.777 ms |
| 4 | 203,869 ops/s | 245,479 ops/s | 245/294 µs | 181/260 µs | 912.148 ms |

三档各 5 轮均完成 1,300,000 条数据 clean-restart 校验，全部错误数为 0。Flush 次数中位数分别为 8/8/8，Compaction 均约 1 次；纯写阶段没有呈现 builder 数量越高越快的趋势，2 builder 混合吞吐中位数约高 5%，但写吞吐更低且 P99 写延迟更高。受轮次波动影响，不更改默认 1 builder。

### WAL-CAS 与 MemTable shards 结构 A/B

真实 DB Put-only，6 轮中位数、collect_stats=0，单位 ops/s；memtable_bytes=1GiB，memtable_entries=10,000,000。memtable_shards_config=0 按当前计算规则为 auto(16 shards)。

| 配置 | sync_wal | 1 线程 | 2 线程 | 4 线程 | 8 线程 |
|---|---:|---:|---:|---:|---:|
| 默认 WAL-CAS + auto16 | 0 | 1,862,274 | 1,533,003 | 1,150,662 | 156,738 |
| WAL-CAS 关闭 | 0 | 1,887,458 | 1,127,275 | 355,710 | 18,982 |
| 默认 WAL-CAS + auto16 | 1 | 375,664 | 362,429 | 285,118 | 178,366 |
| WAL-CAS 关闭 | 1 | 369,313 | 195,251 | 103,353 | 29,389 |
| shards=4 | 0 | 1,919,853 | 1,438,281 | 1,078,065 | 172,746 |
| shards=8 | 0 | 1,842,436 | 1,476,620 | 1,119,231 | 171,616 |
| shards=4 | 1 | 422,900 | 327,102 | 329,769 | 177,268 |
| shards=8 | 1 | 350,986 | 308,402 | 252,721 | 155,824 |

关闭 WAL-CAS 在 8 线程 sync=0 下约下降 87.9%，sync=1 下约下降 83.5%；2/4 线程也明显下降，应保留 WAL-CAS 默认开启。shards=4/8 对比 auto16 的结果随线程数与 sync 契约反复，不能稳健地选出一个替代自动策略，保留 auto16。

### 本 Run 的 Soak 不构成 Flush 长稳证据

虽然四组 10 秒 Soak 都报告 PASS（无错误、live/reopen 校验 0 错、RSS/句柄趋势正常），但每组负载期 flushes=0、compactions=0、immutable=0、flush queue=0；64MiB/400,000 entries 默认 MemTable 在 10 秒内没有达到轮转阈值。写速率约 5.2k–6.4k Put/s。该 Soak 没有触发目标 Flush 路径，必须视为覆盖不足，不得用来判断 builder 的持续吞吐。

修正后 Soak 支持 LSM_SOAK_MEMTABLE_ENTRIES、LSM_SOAK_MEMTABLE_BYTES、LSM_SOAK_LEVEL0_TRIGGER 和 LSM_SOAK_MIN_FLUSHES。负载线程结束后、显式收尾 Flush 之前读取 Stats.flushes；只有负载阶段实际完成的 Flush 才满足门禁。CI 使用 5,000 entries / 4MiB MemTable、L0 trigger 32、最少 4 次负载期 Flush。

## 13. WAL-CAS 自适应聚批策略的验证口径

`wal_cas_batch_us` 是固定聚批窗口；固定模式保留旧语义，即窗口非零时每个 leader 都执行等待。实验性 `wal_cas_batch_adaptive=true` 在固定窗口之上增加准入压力门控：只有已准入 WAL writer 数严格超过 WAL 初始化时缓存的硬件并发数且本次不是显式同步请求，才执行窗口；否则 leader 立即 drain。硬件并发数未知时按 1 作为保守下限。硬件并发数只在 WAL 初始化时查询一次，不允许每个 Append/leader 热路径调用 `std::thread::hardware_concurrency()`。

该门控只影响 CAS leader 的可选微批等待，不改变 WAL 顺序、Append/Sync、durable-boundary 或返回语义。默认仍为 `wal_cas_batch_us=0`、`wal_cas_batch_adaptive=false`；不因单次微基准提升而开启。benchmark 专用环境变量 `LSM_CAS_BATCH_ADAPTIVE=1` 仅用于实验，不由库代码读取。

验收必须同时比较：
- Put-only 的 1/2/4/8 writer 吞吐和 write P50/P95/P99；
- 端到端 8-thread 纯写、读、50% mixed 吞吐/延迟；
- `adaptive_skips` 与实际 batch wait 覆盖，确认纯写超订阅时有足够 leader 执行等待、混合读写时未错误触发；
- 所有运行的错误数、clean-restart 逐键验证，以及同步写请求不被额外延迟。
固定 5µs 只有在 8 writer Put-only 有收益，但 4 writer / mixed 有损失时，不足以修改默认值；应以同轮交错的 adaptive-vs-disabled 端到端结果作为决策依据。


### 自适应 CAS 首轮 A/B 的反例（Run 50776925315）

首轮实现把 `std::thread::hardware_concurrency()` 放在每次 CAS leader 判定内。归档中的 Put-only 结果表明：1 writer 自适应策略跳过了 10,000/10,000 次等待，但吞吐仅 158,610 ops/s，远低于关闭窗口 2,560,664 ops/s；这说明“跳过等待”仍承担了热路径判定成本。8 writer 自适应吞吐 362,370 ops/s，高于无窗口 204,434，但低于固定 5µs 的 452,420。

端到端 8-thread 50% mixed 负载中，自适应吞吐中位数为 179,297 ops/s，低于无窗口 374,180，也低于固定 5µs 的 299,206。所有三组均成功验证 1,300,000 条记录，数据正确性未受影响，但混合吞吐不能接受。

该实现因此不具备生产默认资格。后续把 CPU 并发数移到 WAL 初始化阶段缓存，并新增 diagnostics=1 决策路径日志，重新测量其纯写和混合负载。此轮失败数据保留作为回归基准，不能删除或只挑选 8 writer 的单项收益。


## 14. 估算累计耗时的二次饱和语义（2026-12-21）

`DurationSnapshot::total_ns` 是实际计时样本耗时和；`EstimatedTotalNs()` 按本阶段 `eligible_calls / calls` 外推，二者具有不同的溢出边界。即使原始 `total_ns_overflow=false`，外推乘法仍可能达到 `uint64_t` 上限。

- `EstimatedTotalNsOverflowed()` 必须与 `EstimatedTotalNs()` 配对使用；返回 true 表示原始累计已经溢出，或外推估算触及可表示上限。
- Soak 的 `*_sampled_ms_delta` 仅在原始样本和可差分时输出；`*_ms_delta` 只在原始差分与估算均未饱和时输出数值，否则为 `unavailable`。
- Soak 同时输出 `*_total_ns_overflow`（窗口两端原始累计是否已饱和）、`*_estimate_overflow`（窗口外推是否额外饱和）、`*_cumulative_total_ns_overflow`（当前原始累计是否已饱和）和 `*_total_estimate_overflow`（当前累计外推是否额外饱和）。任一累计饱和时 `*_total_ms` 均为 `unavailable`。
- 触及上限采用保守不可精确报告语义，即使数学结果恰好等于 `UINT64_MAX`，也不把它当作可区分于饱和的普通精确值。

测试覆盖原始累计未溢出但外推超限、精确触及上限以及普通估算路径。

## 15. WAL-CAS completion wait 的自旋预算

`wal_cas_completion_spin_iterations` 控制 CAS follower 等待 leader 完成时的自旋预算：每次未完成轮询先递增迭代计数，迭代数小于预算时执行 `CpuRelax()`，达到预算后调用 `std::this_thread::yield()`；预算为 0 时立即 yield。默认 4000，保持原实现逐次迭代行为。它只改变 CPU 等待策略，不改变 completion 的 acquire/release 条件、WAL 顺序或持久化边界。

库选项可经 JSON 使用 `wal_cas_completion_spin_iterations` 配置；基准进程可用 `LSM_CAS_COMPLETION_SPINS` 覆盖。该环境变量不由库代码读取。Put-only sweep 比较 0/250/1000/2000/4000/8000；端到端 8-thread 50% mixed 比较 250/1000/4000，并归档 completion_spin_iterations/yields。优化判定必须同时看 no-stats 吞吐、P50/P95/P99、错误数与 650,000 条 clean-restart 验证；诊断模式只用于检查 spin/yield 分布。


## 16. SST 顺序迭代器 I/O 计数口径

- `block_reads` / `block_read_bytes` 统计同步 SST 读取并通过 CRC 校验的逻辑数据块；既包含点查 `ReadBlock`，也包含顺序迭代器直接读取。由 `PrefetchDataBlocks` 提前读取的块由 `prefetch_blocks` / `prefetch_bytes` 单独统计，不重复计入同步读取；字节数包含块 trailer，不等同于用户数据字节。
- `block_cache_lookups`、`block_cache_hits`、`block_cache_misses` 是同一组实际 `ShardedLRUCache::Lookup` 事件的进程级计数；命中率按 `hits/(hits+misses)` 或 `hits/lookups` 计算，不能把绕过 cache 的 `block_reads` 当作 miss。共享 cache 模式下的预取前探测计入 Lookup；私有 compaction 预取绕过 cache，不计入 Lookup；无 cache 实例的读取同样不计入。
- `iterator_direct_read_calls` / `iterator_direct_read_bytes` 只统计 `TableReader::Iterator` 自身发起的同步文件读取请求及实际返回字节。私有预取命中完全从缓冲消费，不产生直接文件读取；预算外块按同步读取统计。
- `prefetch_bytes` 统计成功预取块的完整 SST 文件字节数，包含 5B block trailer；私有预取保留完整块与 trailer，Iterator 命中后在内存中校验并解压，不再为压缩类型二次读文件。私有预取单轮总预算为 16MiB，按输入 reader 均分；超预算的剩余块走同步 Iterator 路径。
- 这些计数描述逻辑文件接口工作量，不代表物理设备 I/O 或系统调用数：mmap/page cache、异步批量请求和预取都可能改变底层 I/O 粒度。
- 两项新增迭代器请求计数是进程级 relaxed 原子快照，多 DB 并发时会混合；基准必须在无其他 DB 干扰的独立进程中运行，并在轮次边界调用 `EngineCounters::Reset()`。
- DB 级 `Stats` 暴露上述请求计数，`metrics_integration` 必须在真实后台 Compaction 后断言逻辑块读取与直接文件请求均非零。


## 17. 测量开销校准与低频阶段采样

- `write_path_stats_sample_every` 只降低实际时钟读取和样本记录频率，不代表统计开销也按 1/N 下降。当前每次 eligible 仍会更新原子 eligible 计数；启用统计后还有写入结果、算法工作量等热路径原子计数。
- CI Run 50806981039 的 `metrics-overhead.log` 使用 20,000 次 256B Put、5 轮交错中位数、Put-only 计时、维护在计时区间外。单线程：关闭 650.8ns/op；仅热路径计数 948.1ns/op（+45.67%）；1/64 采样 941.1ns/op（+44.59%）；1/1 全采样 2522.4ns/op（+287.55%）。四线程：关闭 1210.4ns/op；仅热路径计数 1553.9ns/op（+28.38%）；1/64 1588.0ns/op（+31.19%）；1/1 2656.2ns/op（+119.45%）。
- 1/64 与仅计数模式接近，说明主要开销并非来自被抽样的时钟读取/直方图写入，而是每次调用仍执行的 eligible 原子计数和其它热路径计数。不能宣称 1/64 对生产写入只有 1.56% 的观测扰动。
- 当前性能验收的主吞吐结果必须使用 `collect_write_path_stats=false`；启用统计的运行只用于归因，必须同时报告对应观测模式与上述扰动校准。不得用带统计的吞吐直接代表无统计的生产性能。
- 调度提交（Flush/Compaction submit）属于低频事件，必须独立配置为每次全采样（interval=1），不能沿用高频写入的 1/64，否则短窗口提交次数不足 64 时会得到零样本。低频全采样只增加每个后台任务投递的一次计时，不应与每条 Put 的高频计时混为一谈。
- 后续降低开销的方向是减少每条写入的原子 eligible/计数更新（例如经验证的线程局部分片与批量合并），而不是单纯把采样间隔从 64 调大；任何实现必须保持计数不丢失、DB 生命周期隔离、Reset/快照语义和 TSan 安全，并重新执行五轮以上 A/B。
- 直方图采样间隔元数据只在配置值变化时通过 CAS 发布，避免稳定配置下每次 eligible 调用都写同一原子字段；切换到 interval=0 仍会清除快照中的旧配置值。该元数据更新不改变 eligible 序号和采样选择。


## 18. 活动 WAL 阶段计时快照合并

- `DB::GetStats()` 将已轮转 WAL 的 DB 累计计时与活动 WAL 快照合并时，使用饱和加法；若任一输入已溢出，或两者之和超过 `UINT64_MAX`，结果 `total_ns` 固定为上限并设置 `total_ns_overflow=true`。
- 合并后 `calls` 与 `eligible_calls` 也采用饱和加法；`max_ns` 取两侧最大值，采样间隔使用活动 WAL 当前配置。快照仍为弱一致观测，不构成同步边界。

## 19. 放大基准读阶段窗口

- `bench_amplification` 的 RA 分子在所有 Get 完成后、调用 `Compact()` 之前截取，避免把随后 compaction 的输入读取混进点查 RA。WA/SA 仍使用 Compact 后的最终状态。
- 任一 Put、Flush、Get 一致性检查或 Compact 失败均令该行失败；任一行失败时整个基准返回非零退出码，防止无效测量被当作有效结果。


## 20. 调参工具结果字段审计（2026-12-23）

- `lsm_tune` quick/full 每候选轮数统一为 5/7；2/3 轮只适合早期探索，不足以作为方案比较依据。选择仍是候选中位写吞吐最大值，3% 范围内保守优先；输出必须同时解释混合吞吐、尾延迟和背压数据，不能将自动选择结果直接视为生产默认值。
- 写延迟采样保留纳秒原值，P95/P99 使用最近秩 `rank=ceil(p*N)`，数组下标为 `rank-1`。输出字段单位明确为 ns，避免先转整数微秒导致亚微秒样本变成 0。
- `pending_bytes_snapshot` 是每轮收尾 `GetStats()` 的瞬时值，不是负载期间峰值；JSON schema v3 改名为 `median_pending_bytes_snapshot`。不得把它用于描述最大积压或持续增长趋势；峰值应来自 Soak 采样窗口的 high-water 数据。
- `lsm_tune` 的吞吐主评分仍是有限工作负载下的候选筛选，不包含后台稳态吞吐。写阶段和 mixed 阶段分别计时；mixed ops/s 的 operation 单位是读或写操作总数，不是写请求数。sync_wal=0/1 是不同持久化契约，不可合并比较。
