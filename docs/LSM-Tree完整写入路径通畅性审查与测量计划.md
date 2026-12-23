# LSM-Tree 完整写入路径通畅性审查与测量计划

> 文档性质：审查与实施计划，不是完成报告。
> 适用分支：`correctness/integrity-gate-20261213b`
> 原则：先证明完整写入路径通畅且语义正确，再进行性能归因和优化；测量不得改变事务、持久化、调度及回收语义。

## 1. 目标与验收边界

本计划用于系统审查 LSM-Tree 从用户写入入口到 WAL、MemTable、读视图发布、Flush、MANIFEST、Compaction、WAL 回收的完整链路，回答四类问题：

1. **通畅性**：请求是否能够沿预期路径持续推进；是否存在锁竞争、队列阻塞、后台吞吐不足、任务饥饿或资源耗尽。
2. **正确性**：写入成功、可见、持久化和可回收分别具有怎样的边界；任何测量都不能掩盖或改变这些边界。
3. **性能归因**：延迟发生在哪个阶段、哪个等待点、哪个线程/队列；父子阶段和并行任务的重叠必须被正确表达。
4. **可复现性**：基准、Soak、故障注入和 CI 必须使用可解释的工作负载、采样策略、统计窗口和结果状态。

**验收不等于某个吞吐数字达标。** 必须同时具备数据正确性证据、完整路径覆盖、指标口径、可复现实验、资源生命周期验证和最新提交的 CI 证据。

## 2. 事实与约束

- WAL 状态、MANIFEST 权威记录、SST 文件持久化、Sequence 连续完成水位、SuperVersion 发布及旧文件回收属于正确性协议。
- 测量代码只能观察这些流程，不得改变提交顺序、同步策略、锁顺序、线程调度、错误传播和资源生命周期。
- 不得为了降低延迟而取消 WAL durable boundary、减少必要的 Sync、绕过 MANIFEST 提交或提前回收旧文件。
- 所有计时必须使用单调时钟；观测指标不作为事务状态或正确性判断依据。
- 多个 relaxed 原子字段独立读取形成的快照必须标记为弱一致观测，不得伪装成同一时刻的一致快照。
- 历史 profile 只作为历史基线，不能替代当前 HEAD 的实测；代理组件基准不能被描述为 DB 真实阶段分解。
- 本文中的 OPEN/待验证事项不表示已经证明存在数据损坏，也不表示相关实现已经完成。

## 3. 完整写入路径与阶段边界

### 3.1 前台写入路径

按实际调用链核对所有公开入口及其共享实现：

`Put / Delete / Merge / DeleteRange / WriteBatch
  -> 参数与批次校验
  -> Sequence 分配
  -> WAL record encode
  -> WAL append 排队/批次形成
  -> WAL append/write
  -> 按配置触发或等待 WAL Sync
  -> durable-boundary / MANIFEST 记录（适用时）
  -> MemTable 插入
  -> 连续完成水位推进
  -> SuperVersion/读路径可见
  -> 返回调用方`

每个节点需要记录：
- 调用次数、成功/失败次数及错误分类；
- inclusive 延迟分布和最大值；
- 排队等待、锁等待、实际执行时间（适用时分开）；
- 采样 eligible 数、sampled 数、采样间隔；
- 计时范围、累计窗口、线程/队列归属；
- 失败或取消路径是否也被覆盖。

不得把“WAL Append 完成”“WAL Sync 完成”“MemTable 插入完成”“连续完成水位推进”“读路径可见”和“强持久化成功”混为同一个完成事件。

### 3.2 WAL 与持久化路径

需要独立观测并核对：
- record 编码、校验和计算；
- 进入 WAL 写队列的等待；
- 组批等待、批次大小和批次形成时间；
- leader/follower 竞争及前序票号等待；
- Append/write、短写/重试；
- WAL Sync 排队等待与设备同步耗时；
- durable-boundary 回调等待；
- MANIFEST Append、Sync 和 VersionSet 锁等待；
- segment 轮转、预建、文件/目录同步；
- generation obsolete 与延迟回收。

WAL leader Append/Sync 与 follower 等待、CAS 批次等待可能重叠。必须分别报告各自的 inclusive 时间，不得相加后称为 WAL 总耗时。必须区分前序票号等待、CAS 批次完成等待、I/O 阶段和调用者总等待。

### 3.3 MemTable、轮转与读视图发布

测量：
- MemTable 插入与批次内部工作量；
- mutable -> immutable 轮转；
- immutable 入队等待；
- 连续完成水位推进；
- SuperVersion 构建、安装和读线程可见；
- Hazard/RefCount 保护及延迟回收（只在低开销可接受且边界清晰时）。

连续完成水位是 WriteBatch 原子可见性的关键，不允许以最大已完成 Sequence 代替连续完成边界。测量不得在可见性路径增加阻塞锁。

### 3.4 Flush 路径

按真实生产路径划分：
1. immutable 等待被 worker 领取；
2. Flush worker 调度/队列等待；
3. flush mutex 等待；
4. MemTable 遍历与 TableBuilder::Add；
5. TableBuilder Finish（索引、Bloom、Meta、Footer 等）；
6. SST 文件 Flush/Sync/Close；
7. 必要的目录同步；
8. MANIFEST LogAndApply Append/Sync；
9. Version/SuperVersion 发布；
10. replay floor / WAL reclaim 状态推进；
11. obsolete 文件延迟回收。

父阶段与子阶段都可采用 inclusive 计时，但必须在元数据中声明父子关系。父阶段包含子阶段时不能将其分布相加。并行 builder 的 CPU 时间、墙钟时间和任务等待时间必须分别定义，不能混用。

### 3.5 Compaction 路径

按实际路径测量：
- 调度决策、候选文件选择与 planning；
- 输入文件打开、iterator 建立及读放大；
- merge/过滤/删除语义处理；
- Subcompaction 分区与任务排队；
- 输出 TableBuilder 构建；
- 输出文件 Finish、Flush、Sync；
- MANIFEST 提交；
- Version/SuperVersion 发布；
- obsolete SST 删除及目录同步。

区分 planning、排队等待、worker wall time、CPU 工作量、I/O 等待和提交阶段。多 Subcompaction 并行时，worker 时间之和可能大于整体墙钟时间。

### 3.6 恢复与运维路径

建立独立恢复基准，不与普通写路径混合：
- 冷启动打开与 MANIFEST replay；
- WAL generation/segment 扫描及完整性验证；
- WAL replay；
- SST 打开和必要校验；
- 恢复完成可服务时间；
- 恢复后的独立参考模型核对。

记录数据库规模、WAL/SST 文件数量、实际扫描字节数、缓存冷热状态和恢复结果。正确性测试耗时不得被当作生产恢复性能数据。

## 4. 指标统一口径

### 4.1 每个指标的强制元数据

每个指标都必须定义：

| 字段 | 说明 |
|---|---|
| name | 稳定指标名 |
| unit | ns/us/ms、bytes、operations、tasks 等 |
| scope | process / DB / thread / queue / file / operation |
| boundary | 计时开始与结束的精确定义 |
| window | since-open、累计、区间 delta 或单轮 |
| sampling | 全量或每 N 次采样 |
| eligible | 进入计时点的调用数 |
| sampled | 实际进入直方图的样本数 |
| consistency | exact / weakly-consistent |
| relation | parent、child、overlap 或 independent |
| state | disabled / enabled_no_samples / sampled |
| overflow/loss | 饱和、丢失或无法统计的计数 |

所有计数器必须明确单位和是否可重置。累计值做区间差分前必须验证没有 reset、回绕或生命周期切换。

### 4.2 延迟直方图与百分位

- 固定桶直方图必须公布桶边界和返回值语义；百分位是近似桶上界，不得标为精确延迟。
- 明确百分位算法（最近秩）及 P0/P100 行为。
- 直方图 `count` 表示实际样本数，不代表请求数；请求数由 eligible/operation counter 提供。
- 报告 eligible、sampled、采样间隔和采样状态；不能只输出 P50/P95/P99。
- 直方图桶、count、total、max 分别 relaxed load 时，快照只能标记 weakly-consistent；分位数和均值仅供趋势观察。
- total_ns 的原子累计存在溢出可能，必须定义饱和或回绕策略，并报告溢出状态。
- 不同采样率或不同窗口的数据不得直接合并成一个分布。

### 4.3 三态与零值

必须区分：
- `disabled`：统计未启用；
- `enabled_no_samples`：统计已启用，但当前窗口没有完成样本；
- `sampled`：至少有一个有效样本。

真实零值只能在采集确实执行且测量值为零时表达。缺失字段、未覆盖阶段和真实零值不能混用。

### 4.4 计时重叠与聚合

- 父子阶段采用 inclusive 时长时不得求和。
- 并行任务的累计 worker time 与端到端 wall time 分开输出。
- 需要独立的端到端请求计时，作为用户可见延迟的主要依据。
- 如需计算阶段占比，必须使用互斥的 exclusive 区间或明确的关键路径模型；不得用独立直方图分位数相减推导子阶段分位数。
- 锁等待与锁持有时间分别统计，明确是否包含条件变量等待、重试或并行阶段 unlock 的时间。

## 5. 队列、锁与后台通畅性

### 5.1 队列指标

每条关键队列至少应具备：
- 当前深度、峰值深度；
- enqueue/dequeue 总数；
- 入队等待/任务排队等待分布；
- 任务年龄（oldest age）；
- 完成速率、生产速率；
- 失败、取消、丢弃和重试数；
- inflight 数、最长运行时间；
- backlog 增量与积压持续时间。

任务入队时间使用 steady_clock。为控制热路径成本，任务时间戳应随任务元数据携带，避免在高频采样路径额外分配；若采用抽样年龄估计，必须声明抽样方法及误差边界。

### 5.2 锁指标

对 flush、compaction、VersionSet/MANIFEST、WAL 等关键锁分别定义：
- acquire attempts；
- contended acquisitions；
- wait duration；
- hold duration；
- 最大等待/持有时间；
- 超时或取消数（如适用）。

锁持有时间必须在所有 unlock/relock 路径正确闭合。不能将包含并行任务执行时间的外层计时器直接称为 mutex hold time。

## 6. 测量开销与观测扰动

必须增加独立开销校准，至少对照：
1. metrics disabled；
2. 低采样率（例如写路径 1/64）；
3. 全量采样（仅限可控测试）；
4. 只启用计数器、不启用延迟计时。

比较吞吐、P50/P95/P99、CPU、分配量、锁竞争和写放大。固定硬件、编译器、构建类型、数据集、线程数、缓存状态和运行时长，重复多轮并报告离散程度。

开销基准不能与产品功能正确性测试混合。不得通过自动调速、动态改写 Bloom/filter 参数或在采样期间改变后台限速来制造性能结果。

## 7. 基准与 Soak 工作负载

每个性能结果必须记录：
- commit SHA、编译器/版本、构建选项、OS/内核、文件系统和存储设备；
- DB options、压缩、Bloom、MemTable、WAL Sync 策略；
- key/value 分布、数据规模、写入/覆盖/删除/混合比例；
- 线程数、读写比例、运行时长、预热时长；
- cache 状态、后台线程数、限速配置；
- 采样策略和测量开销配置；
- 错误数、超时、后台任务状态和结束时 pending bytes。

至少覆盖：
- 单线程与多线程写；
- Put/Overwrite/Merge/Delete/DeleteRange/WriteBatch；
- sync 与非 sync 写；
- 小批次与大批次；
- 高并发 WAL 组提交；
- Flush 频繁与 Flush 堵塞；
- Compaction 稳态、突发和积压；
- 读写混合及快照持有；
- 长时间运行与恢复启动。

Soak 必须证明真实 Flush 和 Compaction 路径被触发。显式调用 Flush/Compact 的结果应标为前台触发，不得伪装成自然后台触发。只观察到队列深度或 pending bytes，不代表后台任务已经完成。

## 8. 专项正确性与测量联动测试

### 8.1 写入与原子可见性
- Put/Delete/Merge/DeleteRange/WriteBatch 的所有入口；
- Sequence 分配后异常、MemTable 中途失败、完成水位推进失败；
- 低 Sequence 延迟、高 Sequence 提前完成；
- 并发 Get/MultiGet/Iterator/Snapshot；
- WAL 已同步但 MemTable 尚未完成的交错；
- 线程池停止和 DB 析构交错。

### 8.2 WAL 与 MANIFEST
- WAL 部分写入、短写、CRC 错误；
- segment 中间/最高文件丢失；
- generation 元数据和 durable boundary 丢失/回退；
- WAL Sync 成功但 MANIFEST 提交失败；
- MANIFEST Sync 成功与回调乱序；
- 跨 segment WriteBatch、重复/空洞 Sequence；
- Reset 与并发写入、删除失败和二次崩溃；
- legacy/unverified 库恢复边界。

### 8.3 Flush/Compaction 与文件回收
- SST 写入/Sync 失败；
- MANIFEST 提交失败；
- MANIFEST 成功但 SuperVersion 发布失败；
- Compaction 输出失败、旧 SST 删除失败；
- Flush replay floor 与 generation obsolete 交错；
- 并行 builder/Subcompaction 的取消、异常和资源回收。

### 8.4 测量自身测试
- 桶边界、0/1/MAX 延迟、百分位、空样本；
- 多线程并发 Record 与 Snapshot；
- eligible/sample 计数与采样间隔；
- disabled/no sample/zero 三态；
- 计时器异常退出和 RAII 生命周期；
- 计数器溢出/饱和行为；
- 队列 enqueue/dequeue/inflight 计数守恒；
- 任务取消/失败时不泄漏 inflight；
- 观测关闭时不读取时钟（可通过可注入 clock 或测试钩子验证）；
- 采样率变化和窗口重置边界。

故障注入结果必须区分 PASS、PRODUCT_FAIL、INJECTION_MISS、FIXTURE_FAIL、ENV_FAIL、INDETERMINATE、INCOMPLETE。注入未命中绝不能记为 PASS。

## 9. 执行优先级与工作包

### P0：先建立可信测量与端到端闭环
- P0-1：统一指标字典、单位、边界、窗口、采样和一致性元数据。
- P0-2：前台写入端到端延迟与 WAL Append/Sync/MANIFEST 阶段边界。
- P0-3：eligible/sample/disabled/no-sample/zero 口径完整贯通 API、property 和 benchmark 输出。
- P0-4：修正锁等待/持有定义，审查计时器在 unlock/relock 路径的作用域。
- P0-5：Flush 和 Compaction 的真实路径阶段计时，明确父子/并行重叠。
- P0-6：Soak 证明后台 Flush/Compaction 实际运行并完成。
- P0-7：指标单元测试、并发快照测试和测量开销基准。
- P0-8：统一 profile 元数据头，输出 commit、配置、采样、环境与结果状态。

### P1：后台通畅性与深度归因
- P1-1：Flush/Compaction/WAL 队列等待、任务年龄、速率和 inflight。
- P1-2：关键锁竞争分布与持有时间。
- P1-3：Flush MANIFEST 提交、SuperVersion 发布、WAL reclaim 的精确阶段指标。
- P1-4：Compaction planning、input read、merge、output、commit、obsolete cleanup 指标。
- P1-5：WAL generation/segment 生命周期及 durable boundary 观测。
- P1-6：恢复启动时间线与扫描规模基准。
- P1-7：属性输出和运维诊断格式统一。

### P2：长期运行与诊断质量
- P2-1：长时间 Soak、积压增长率和稳态判断。
- P2-2：多 DB 隔离与进程级指标归属。
- P2-3：指标丢失、饱和、重置和采样偏差审计。
- P2-4：性能结果自动归档和跨提交比较。
- P2-5：关键路径分析及可选 tracing；默认不得在热路径进行高成本全事件记录。

## 10. 实施与验证门禁

每批同类问题应集中修改，再统一测试，避免逐个小问题触发多轮无意义 CI。每次代码验证必须以本次提交 SHA 为准。

### 本地/CI 构建
- 按项目规则执行全量清理后重新配置和构建；
- Linux GCC Release/Debug；
- Windows MSVC Release；
- TSan 并发测试；
- 完整 CTest；
- 写入、WAL、MANIFEST、Flush、Compaction、Snapshot、Checkpoint、Crash/Recovery 专项；
- Soak 与测量开销 A/B。

### 验收条件
1. 所有指标都有定义、单位、范围、采样和一致性说明。
2. 端到端写入路径每个重要阶段均有覆盖，未覆盖项显式标记。
3. 真实 Flush/Compaction 路径被触发且有完成证据。
4. 队列与锁数据能解释积压和等待，不只提供瞬时深度。
5. 统计开销经过 A/B 测量，且默认配置的扰动可接受。
6. 所有测量失败路径和取消路径不改变业务错误语义。
7. 所有 correctness tests、Sanitizer、平台构建和最新 HEAD CI 通过。
8. 报告包含原始数据、配置、环境、SHA、样本数和统计方法。
9. 未通过、未执行、未命中和环境失败必须分别报告，不得用一个 PASS 汇总掩盖。

## 11. 当前状态记录

本节只记录已知的历史事实，后续必须随提交和 CI 更新，不可将计划项自动勾选为完成。

- 已有固定桶延迟直方图及写/Flush/Flush Build/Compaction 计时入口。
- 已对写路径采样分母、采样数、采样间隔和 Soak 输出状态做过修正；直方图快照仍需遵守弱一致语义。
- 已明确独立组件 Flush 基准只是 proxy，不是 DB 真实 Flush 的阶段分解。
- 已有 WAL/MANIFEST durable-boundary 相关测量工作，包括 WAL 等待阶段拆分；仍需结合当前 HEAD 源码逐项核实覆盖边界。
- 已有观测开销基准的实施记录；必须以当前 HEAD 的实际 CI/基准结果重新确认，不沿用旧提交的通过结论。
- 既往历史 profile 曾出现后台 Flush 未触发的样本；后续 profile 必须输出实际触发/完成计数。
- 任何历史性能数字仅作为历史参考，不能代替当前硬件、当前 SHA 的新基线。
- 本文创建时分支 HEAD 为 `568ac16159869480b438ce360d152a9ecf55c7b3`；后续推送文档的提交 SHA 只表示文档入库，不表示上述工作包已经实现或通过验证。

## 12. 每轮审查记录模板

每次更新计划或执行状态时，按以下格式留档：

| 字段 | 内容 |
|---|---|
| 日期 | YYYY-MM-DD |
| commit SHA | 完整 SHA |
| 工作包 | P0-x / P1-x / P2-x |
| 修改文件 | 完整路径列表 |
| 指标口径变化 | 变化前、变化后及兼容性 |
| 测试范围 | 命令、CTest 名称、平台 |
| 结果 | PASS / FAIL / INCOMPLETE / ENV_FAIL 等 |
| CI | 对应最新 SHA 的 run URL |
| 未完成项 | 明确列出，不隐去 |
| 风险 | 对正确性、性能、兼容性的影响 |

---

**最终原则：先保证数据路径真实、完整、可证明，再用低扰动、可审计的测量解释性能。任何性能优化都不能以削弱持久化、原子可见性或恢复完整性为代价。**


## 13. 2026-12-21 测量审计补充

- 最新已完成验证基线：commit `58a305adfe234b70e799c6c62c57e3ff7ba503ea`，Linux GCC Release 与 Linux TSan 均通过；Windows MSVC 按开发期策略跳过。对应 CI Run `50755710182`。
- 该提交的 CI profile 使用 1/1 全采样，输出的 4 线程 Put 负载为 20,000 ops、0.106s、约 188,103 ops/s；该值是单次、全采样诊断值，不作为生产性能基线。
- 观测开销实验发现 full_1_1 相对 disabled 的单轮中位数差异较大（1 线程 +96.23%，4 线程 +55.34%）。由于原实验将 Put、显式 Flush、显式 Compact 混合计时，且小 MemTable 下后台任务次数随模式变化，该批数据只说明全量计时有明显扰动，不作为精确开销结论。
- 原 `counters_only` 命名不够准确：选定高频前台阶段 sample_every=0 不读取时钟，但 Flush/Compaction 等低频阶段仍全量计时。后续统一称为 `hot_path_counters_only`，避免误解为全库无时钟采集。
- 本轮重构后开销基准改为 Put-only：预构造 key、在计时外创建线程/DB、按操作数提高 MemTable 阈值、计时结束后显式 Flush/Compact；后台真实阶段覆盖由 `metrics_integration` 单独验证。
- 当前阶段只建立测量可信度，不以单次 profile 的阶段 inclusive 时间直接确定库代码优化点。实际性能重构必须使用同一负载、同一 WAL Sync 契约、同一选项与环境，至少 5 轮独立测量，并同时检查吞吐、P50/P95/P99、写放大、后台积压、错误数与恢复正确性。


## 14. 实际 DB 写入性能基准入口

新增 `lsm_bench_write_contention` 作为生产写入路径性能基准入口，与 `lsm_write_path_profile` 的强制小 MemTable 诊断负载区分：

- 矩阵覆盖 `sync_wal=0/1`、1/2/4/8 写线程，每个组合独立建库并重复执行；默认 5 轮，报告中位数、最小值和最大值。
- key 预构造，线程创建和 DB 析构/最终 Flush 不计入 Put throughput；大 MemTable 避免本基准混入后台轮转，真实后台吞吐另由 Soak 测量。
- 输出 1/64 采样的 write P50/P95/P99 桶区间、eligible/sample 数、WAL records/batches/avg_batch、write lock/MemTable/WAL 关键阶段估算和完整构建元数据。
- `sync_wal=0` 与 `sync_wal=1` 是不同持久化契约，分别报告，不跨契约比较单一吞吐。
- 当前提交已加入 Linux CI 运行入口，但本项必须等最新 HEAD 的 GCC/TSan 完成后，才能将结果登记为有效基线；尚未获得的数值一律 N/A。


## 15. 2026-12-21 当前 HEAD 实测结果与下一轮单变量实验

- 通过验证的测量提交：fee4a7b988e7f0e4da713e83ecab91fc723b5359；CI Run 50765287870。Linux GCC Release 全量构建、CTest、Soak、Profile、观测开销、真实写入矩阵和 CAS A/B 成功；Linux TSan build/smoke 成功；Windows MSVC 开发分支按策略跳过。
- 环境：Ubuntu 26.04.1 / Linux 7.0.0-1024-azure / AMD EPYC 7763 / 4 logical CPU / GCC 15.2.0 / CMake 4.5.1 / ext4。
- 真实 Put-only 基准 6 轮中位数：sync=0 的 1/2/4/8 线程为 1,920,078 / 1,520,013 / 1,190,621 / 167,632 ops/s；sync=1 为 407,861 / 336,879 / 332,458 / 203,103 ops/s。所有 sync 契约分开，观测关闭为主结果。
- 当前 1/64 指标采样开销仍达约 26.7%–28.9%（4/1 线程），全量采样更高；因此不以 instrumented 吞吐作为生产主结果。
- CAS 窗口 0/5/10µs 的 8 线程端到端 3 轮实验中，纯写中位数为 209,684 / 369,194 / 352,484 ops/s，混合吞吐为 247,201 / 245,464 / 245,940 ops/s；1.3M key clean-restart 验证全部通过。跨 CI 结果不稳定，默认窗口仍保持 0。
- 初步 Flush builder 1 vs 4 的 3 轮对照只改变该选项，纯写中位数约 +16.4%，混合约 +1.8%，但样本量不足、后台 flush 数和聚合时间接近，不能据此调整默认值。
- 下一批已经安排：Flush builders 1/2/4 的 5 轮交错端到端 A/B；4/8 writer × Flush builders 1/4 的持续 Soak；真实 DB 写入基准中 WAL-CAS=0 与 1、MemTable shard=4/8/默认 auto(当前 1GiB 基准预算映射到 16 shards) 的并行 A/B。
- 本轮未改变 WAL durable boundary、MANIFEST commit、sequence watermark、write admission、MemTable sharding 算法或任何生产默认值。所有上述 A/B 都是测量实验，不代表生产优化已完成。


## 17. 2026-12-21 Soak 覆盖门禁与结构 A/B 结果

- Run 50767979539 / commit 0b7720fd15b8c29c75871958e19b940520a7219e 的 Linux GCC、CTest、所有基准步骤及 TSan 均通过；Windows MSVC 因开发期策略跳过。
- Flush builder 1/2/4 五轮端到端中位数：纯写 230,047 / 196,161 / 203,869 ops/s；混合 249,428 / 261,943 / 245,479 ops/s；写 P95/P99 239/271、245/283、245/294 µs。全部 15 组恢复 1.3M 记录正确。没有稳定的整体吞吐与尾延迟收益，不更改默认 builder=1。
- WAL-CAS 关闭导致 Put-only 多线程吞吐大幅下降；8 线程 sync0 由 156,738 降至 18,982 ops/s、sync1 由 178,366 降至 29,389 ops/s，默认 WAL-CAS 保持开启。
- MemTable shards 4/8 与自动 16 分片的吞吐差异随线程数、Sync 语义变化，不存在跨矩阵稳定优胜者，保留自动分片算法。
- Run 50767979539 原 4 组 10 秒 Soak 均未触发后台 Flush（负载期间 flushes=0），尽管最终校验和资源趋势 PASS；禁止把该结果当作 Flush builder 长稳覆盖。已在 Soak 中增加实际 load_flushes 门禁，并设置实验专用 5k entries/4MiB MemTable、L0 trigger 32、min 4 flushes 重新跑该组实验。


## 15. 自适应 WAL-CAS 聚批 A/B（2026-12-21）

- 当前实验策略默认关闭：`wal_cas_batch_us=0`、`wal_cas_batch_adaptive=false`。自适应门控由已准入 writer 数与硬件并发线程数比较，只在超订阅且非显式同步写时执行 CAS leader 聚批等待。
- 新增 benchmark 环境覆盖 `LSM_CAS_BATCH_ADAPTIVE`，并在 `bench_mt` / `bench_write_contention` 配置行输出实际值；新增确定性边界测试 case54。
- CI 采用交错顺序比较无等待、固定 5µs、自适应 5µs；包括 Put-only 1/2/4/8 writer 矩阵与 8-thread 端到端写/读/mixed/clean-restart 验证。
- 在新一轮 Linux GCC/TSan 完成前不宣称自适应策略可用或开启默认；失败的 A/B 结果应作为否决依据而非调参到单项胜出。


## 16. 自适应 CAS 首轮性能回退与热路径修正

- Run `50776925315`（commit `cd394779278ded88ee4f296f9e5e594c468b6074`）Linux GCC/TSan 全通过，但首轮自适应 A/B 未达到性能验收。
- Put-only 1 writer：关闭窗口 2,560,664 ops/s，自适应 5µs 158,610 ops/s；1 writer 自适应统计显示 10,000/10,000 leader 都跳过等待，故巨大损失来自判定路径额外开销，而非实际聚批等待。
- Put-only 8 writer：关闭窗口 204,434，自适应 362,370，固定 5µs 452,420 ops/s。
- 8-thread 50% mixed：关闭窗口 374,180，自适应 179,297，固定 5µs 299,206 ops/s。所有轮次均 1,300,000 条 clean-restart 验证成功，但混合吞吐显著回退。
- 修正：将 `hardware_concurrency()` 查询移到 WAL 初始化阶段缓存；新增 diagnostics=1 的端到端 decision-path 归因。重新验证之前，不把 adaptive 或固定 5µs 开启为默认。


## 18. 估算累计耗时溢出审计（2026-12-21）

- 审计基线分支 HEAD：`e16fa5d1dc273fb5dd5591263cb5e310af49315a`。本轮在该基线上连续提交了指标 API、单元测试与 Soak 输出修正；代码提交分别为 `ba8a65e966865086c2a72bea9ea2bba7e8b2805a`、`5c68438690a1a8ddfb0e2bbb464d19da0e6d162a`、`307b00231c6ae3432551b512ae5ba8701bade867`。
- 缺口：`EstimatedTotalNs()` 在原始 `total_ns` 未溢出时，仍可能因 `total_ns * eligible_calls / calls` 外推达到 `uint64_t` 上限；旧接口只返回饱和值，Soak 会将其格式化为普通数值。
- 修正：新增 `EstimatedTotalNsOverflowed()`；Soak 窗口估算与累计估算分别报告饱和状态，任何不可精确估算的耗时均输出 `unavailable`，不再输出貌似精确的毫秒值。原始样本耗时差分仍可在原始累计未溢出时单独保留。
- 新增测试：原始累计未溢出但外推超限、恰好触及 `UINT64_MAX`、正常估算不溢出。
- 后续修正：Soak 的 `*_estimate_overflow` 与 `*_total_estimate_overflow` 只报告外推本身的饱和；原始累计饱和由 `*_total_ns_overflow` 单独报告，避免两个原因被重复归类。对应提交 `94dc7ae457a4cd0802ad10ab7bf7a481785fb53d`。
- 验证状态：本记录写入时尚未取得本轮最终 HEAD 的 CI 结果；不得将本轮修改标记为验证通过。下一步要求 Linux GCC Release 全量构建/CTest/Soak，以及 Linux TSan metrics 测试通过。开发阶段 Windows 继续按既定策略跳过，主分支合并前恢复三平台验证。


## 17. CAS 完成等待预算 A/B 下一阶段

Run `50779277331`（commit `e16fa5d1dc273fb5dd5591263cb5e310af49315a`）完整通过 Linux GCC、Linux TSan；Windows 按开发策略跳过。

### 自适应聚批缓存修正结果

测试环境为 Ubuntu 26.04.1、Linux 7.0.0-1024-azure、AMD EPYC 7763 64-Core Processor（当前 runner online CPU=4）、GCC 15.2、Release、ext4。所有 Put-only 结果为 6 轮中位数，collect_stats=0：

| writer threads | disabled 0µs | fixed 5µs | adaptive 5µs |
|---:|---:|---:|---:|
| 1 | 1,878,574 | 600,200 | 1,832,234 |
| 2 | 1,489,194 | 445,781 | 1,475,290 |
| 4 | 1,128,638 | 590,497 | 1,117,527 |
| 8 | 151,302 | 378,438 | 315,628 |

相对 disabled，缓存修正后的 adaptive 在 1/2/4 writer 分别约 -2.5%/-0.9%/-1.0%，8 writer +108.6%。固定 5µs 在低并发严重损失，不作为默认候选。

### 端到端 8 writer A/B

三轮交错、每轮 800,000 写或 800,000 混合读写操作；每次重启校验 1,300,000 条记录，全部通过。吞吐和延迟 P50/P95/P99 取三轮中位数：

- disabled: 纯写 222,046 ops/s（2/241/282µs）；mixed 249,998 ops/s（3/175/255µs）。
- fixed 5µs: 纯写 349,605 ops/s（6/121/323µs）；mixed 233,885 ops/s（10/131/217µs）。
- adaptive 5µs: 纯写 338,081 ops/s（3/124/307µs）；mixed 261,654 ops/s（3/170/261µs）。

adaptive 相对 disabled：纯写 +52.3%，mixed +4.7%；mixed P50/P95 基本持平略好，P99 约 +2.4%。它显著优于固定 5µs 的 mixed 负收益。诊断表明纯写阶段 8 writer 下 leader 会发生实际聚批；mixed 阶段绝大多数 leader 跳过窗口，避免固定等待。此结果支持保留 opt-in adaptive 档，但样本仅来自 4 online CPU 的 Linux runner，不足以将其作为跨硬件库默认值；`wal_cas_batch_us=0`、`wal_cas_batch_adaptive=false` 仍维持。

### Flush builder 与结构参数结果

Flush builder 1/2/4 的五轮端到端中位数：
- builder1：纯写 282,177 ops/s；mixed 258,218 ops/s。
- builder2：纯写 251,237 ops/s；mixed 258,828 ops/s。
- builder4：纯写 250,447 ops/s；mixed 257,034 ops/s。
没有证明提高 builder 数可提升稳态吞吐，因此默认仍为 1。四种持续 Soak (4/8 writers × 1/4 builders) 的 load 阶段 flush 数均远高于最小 4 次；所有场景错误数为 0，live/reopen 100,000-key verification 通过，RSS 和 handle 的前后半程趋势稳定。
- 禁用 WAL-CAS 的 Put-only（sync=0）吞吐 1/2/4/8 threads 为 1,703,773/1,114,382/348,344/19,285 ops/s；CAS leader 是高并发关键能力。
- shards4 相对 auto 的吞吐 1/2/4/8 为 1,853,292/1,393,356/1,029,420/167,031；shards8 为 1,880,623/1,507,397/1,143,179/160,891。没有稳定优于自动 shard 的跨线程结果，保持 auto。

### 后续目标：完成等待自旋预算实验

写路径归因显示 completion_wait 明显高于 WAL append_io 和 Sync；继续把等待成本拆成自旋与 yield，新增 `wal_cas_completion_spin_iterations`，默认 4000（保持旧行为），基准覆盖 0/250/1000/2000/4000/8000；端到端用交错顺序比较 250/1000/4000。未通过两类负载的综合验收前不改默认。


## 19. SST 顺序迭代器 I/O 计数缺口（2026-12-21）

- 审计发现：原 `EngineCounters::block_reads/block_read_bytes` 只在 `TableReader::ReadBlock` 中增加；Compaction 的 `TableReader::Iterator::LoadBlock` 绕过 block cache 并直接调用 `RandomAccessFile::Read`，因此其顺序读块没有进入块读取计数。仅看旧计数会漏掉该路径。
- 修正：顺序迭代器通过 CRC 后也累计逻辑块数与块字节；新增 `iterator_direct_read_calls/iterator_direct_read_bytes`，单独记录迭代器直接同步读取请求数与实际返回字节。逻辑块数与读取请求数严格分开，避免将一次窗口读取误当成多个底层请求。
- 预取命中后的 trailer 读取计入迭代器直接读取请求；压缩块回退 `ReadBlock` 时逻辑块仍由 `ReadBlock` 计数，避免重复累计。预取数据块继续使用独立 `prefetch_*` 计数。
- `Stats` 新增字段追加到结构末尾，保持旧版聚合初始化字段顺序；`EngineCounters::Reset()` 同步清零新增字段。
- `tests/test_metrics_integration.cpp` 在真实后台 Compaction 后验证逻辑块读取和迭代器直接文件读取请求均非零。
- 验证边界：此前提交 `d6c594e8e52110a39dd282ce1f04d49d2799a664` 的 Linux GCC Release/CTest/Soak/性能矩阵与 Linux TSan 对应 Run `50782564435` 均成功，Windows MSVC 按开发策略跳过；本节代码改动晚于该 Run，必须以新 HEAD 的 CI 结果重新确认，不沿用旧 Run 的 PASS。


## 20. 测量扰动与低频阶段采样修正（2026-12-22）

### CI 实测观测开销

CI Run `50806981039` / commit `90853dfb591ba04e87c31454d857e0bbce0a9718` 的 `metrics-overhead.log`：20,000 次 256B Put、5 轮交错中位数，计时只覆盖 Put，Flush/Compact 在计时外。

| writer | 关闭统计 | 仅热路径计数 | 1/64 | 1/1 |
|---:|---:|---:|---:|---:|
| 1 | 650.8 ns/op | 948.1（+45.67%） | 941.1（+44.59%） | 2522.4（+287.55%） |
| 4 | 1210.4 ns/op | 1553.9（+28.38%） | 1588.0（+31.19%） | 2656.2（+119.45%） |

结论：1/64 的实际吞吐扰动仍然很高；它与仅计数模式接近，指向每次 eligible 原子更新及其它热路径计数是主要成本，而不是 1/64 样本的时钟读取。不能把 1/64=1.56% 采样率误读为 1.56% 性能开销。

### 本轮修正

- `flush_schedule_submit` 与 `compaction_schedule_submit` 改为 interval=1。它们是低频后台投递事件，使用写入 1/64 间隔会在短 Soak 中因事件数小于 64 而没有任何样本。
- 不改变生产默认配置、WAL durable boundary、MANIFEST commit、Sequence completion watermark 或恢复语义。
- 现有主性能矩阵必须以 `collect_write_path_stats=false` 为准；有统计数据只作归因，报告必须披露采样配置与观测开销校准。

### 后续必须完成

1. 审计每条 Put 路径上所有 eligible 原子更新和计数器更新，按调用频率、缓存行共享、是否可线程局部聚合分类。
2. 设计线程局部分片/批量合并的计数实现，先证明 DB 实例生命周期隔离、快照弱一致契约、Reset 语义、线程退出回收和 TSan 安全，再实施。
3. 增加高频写入、低频 Flush/Compaction、并发多 DB 三类测量扰动 A/B；至少五轮独立交错运行，保留原始结果。
4. 只有无统计吞吐、尾延迟、计数完整性和 TSan 均通过后，才能将新计数实现用于常规归因。此阶段不调整任何生产默认参数。


## 21. 直方图采样配置发布语义修正（2026-12-22）

- 复核上一批 `MarkEligible()` 热路径改动时发现：只在 `0 -> non-zero` 时发布采样间隔，会使同一直方图先启用采样、后关闭采样时，快照仍保留旧 interval，违背 interval=0 的测量语义。
- 修正为先 relaxed load，只有配置值确实变化时才执行一次 compare-exchange；稳定配置下不再每次写入该共享字段，切换到 0 或其它非零值时仍更新快照元数据。采样序号仍由同一个 eligible 原子计数器分配，未改变采样次序定义。
- 新增单元测试覆盖 64 -> 0 -> 8 的配置切换与 eligible 连续性。
- 该计时配置应在并发工作线程运行期间保持稳定；动态切换仅用于受控边界，不作为多配置并发调用同一计时器的支持承诺。
- 验证状态：代码与测试已集中提交；必须以本节最终提交 SHA 对应的 Linux GCC/CTest 与 TSan 结果为准。此前 CI 不自动覆盖本次修正。


## 22. 高频计数分片与采样口径重构（2026-12-22）

- 当前实现使用有界生产者槽：128 个独立线程槽和 1 个共享 overflow 槽。线程首次触碰指标时领取槽位，线程退出时释放槽号；TLS 只保存槽位编号，不保存计数器指针。
- 每个计数器仅为实际触碰的槽位懒分配分片，分片由计数器持有，最多 129 个。槽号可以在线程退出后复用，因此分片数量不会随着历史线程创建/退出次数无限增长。超过 128 个同时活跃的指标线程时，共享 overflow 槽继续使用原子饱和更新，代价是超额线程之间增加竞争，但不会漏计。
- `eligible_calls` 是各槽位实际计时点的饱和求和；`calls/count` 只表示真正完成计时的样本数。多线程采样按槽位独立推进，不再保证等于全局调用序号的 `floor(eligible/N)`；报告必须披露 `per_shard_sampling` 和实际 `sampled/eligible`，不能根据配置间隔伪造样本数。
- `AtomicLatencyHistogram` 独立使用时默认仍为 1/64；DB 构造期在工作线程启动前显式设置写入/Flush/Compaction 直方图的间隔。计时配置在并发工作线程运行期间必须保持稳定；受控顺序重配置一旦跨越已有 eligible 数据，快照标记 `mixed_sampling_intervals`。
- 直方图样本数或桶计数饱和时，百分位边界不可用；阶段耗时外推只有在采样启用、样本与 eligible 分母非零、计数未饱和且配置没有混合时才可用。未采样/配置混合必须报告 unavailable，而不是用 0 或 `UINT64_MAX` 冒充耗时。
- DB 侧已退役 WAL 汇总器的采样间隔必须与活动 WAL 对应阶段一致，特别是 CAS hole wait；否则轮转合并会把不同采样策略混成一个阶段。
- 生产默认采集开关不变，写入持久化、WAL/MANIFEST 事务、序列完成水位和恢复语义不变。性能收益以本节最终提交对应的完整 Linux GCC/CTest、metrics overhead 校准、实际写入矩阵和 Linux TSan 结果为准；未完成的 CI 不得登记为 PASS。


## 23. 独占槽单写者快路径与分片目录懒分配

- 普通 producer slot 在任一时刻只由一个存活线程持有； eligible、样本 calls、累计耗时、直方图桶和最大值可用 relaxed atomic load/store 完成，不需要每次 CAS RMW。Snapshot 仍读取 atomic，不引入普通非原子数据竞争。 线程退出释放槽位采用 release，后续线程领取槽位采用 acquire，确保复用槽位时新 owner 观察到前一 owner 的最后更新。
- overflow slot 可能由多个超额线程同时写，继续使用 CAS 饱和加法/增量/最大值更新；分片分配失败的共享后备路径也继续用 CAS。不得把单写者优化套用到这两条共享路径。
- 每个计数器的槽目录（mutex、129 个原子分片指针和 owned shard 列表）改为首次使用时 CAS 发布的懒分配对象。未启用/未触碰的指标仅保留一个目录指针和后备计数器，避免大量 DB 统计字段常驻 129 个指针表。
- 目录在计数器析构时统一销毁；DB/WAL 析构必须先停止并 join 所有使用该对象的工作线程。Snapshot 通过目录互斥锁遍历 owned 分片，单个分片数据仍由 relaxed atomic 保持弱一致快照语义。
- 性能验收必须重新跑关闭观测、仅计数、1/64、1/1 四模式与实际 DB 写入矩阵；同时跑 160+ 并发 overflow slot、线程 churn、Linux TSan。若单写者快路径不能在基准中降低开销，或引入任何丢计数/竞态，则回退，不改变计数正确性契约。


## 24. WAL metadata commit 采样一致性与 Soak 溢出输出收尾

- `metadata_commit_duration_` 覆盖 WAL durable-boundary 与段范围 MANIFEST 元数据回调，属于 WAL 高频写路径的一部分；它必须与 `stats_sample_every` 一致，不能因默认 interval=1 而意外全量计时。
- DB 侧 `wal_metadata_commit` 汇总器与活动 WAL 同样采用 `write_path_stats_sample_every`。WAL 代际轮转后合并快照不得将相同阶段误标记为 mixed sampling。
- Soak 的计时窗口在 calls 或 eligible 累计计数发生饱和时，不再输出看似精确的数值差分；改为输出 `unavailable` 和对应 overflow 标记。
- 写入、Flush、Flush Build、Compaction 直方图的采样比例只有在 count 与 eligible 都未溢出时才标记 available；eligible 饱和后不得继续把 sampled/eligible 比例当作精确值。
- 验收包含 interval=8 的真实显式同步写，确认 WAL metadata 回调的 active 与 DB 汇总口径一致；并通过 Linux GCC/CTest/TSan 和完整写入性能矩阵。


## 25. 测量结果可用性、弱一致直方图与扰动分布（2026-12-22）

### 当前 HEAD 的测量扰动实测

CI Run `50956957121` / commit `70b02e50347172ae42b7ccda73a8ebedaeda4497` 在 Linux GCC Release 下执行 `lsm_bench_metrics_overhead 20000 5`。负载为每轮 20,000 次 256B Put，关闭 Sync WAL；线程预热和分片初始化在计时窗口外；计时只覆盖并发 Put，Flush/Compact 在计时外。每个线程数下四种模式按轮次交错，报告使用 5 次测量的中位数。

| writer threads | disabled | counters only | 1/64 | 1/1 |
|---:|---:|---:|---:|---:|
| 1 | 616.1 ns/op | 866.9 (+40.71%) | 911.2 (+47.90%) | 2,766.6 (+349.05%) |
| 4 | 1,220.7 ns/op | 1,369.6 (+12.20%) | 1,490.7 (+22.12%) | 2,184.5 (+78.95%) |

1/64 是实际 observed ratio 312/20,000=1.56%，而不是性能成本比例。计数器仅开启就造成显著扰动，因此正式写入吞吐基线采用 `collect_write_path_stats=false`；启用测量的数据仅用于归因，并必须附带对应 overhead calibration。

### 本轮口径修正

- 采样比例的可用条件为 eligible 分母非零、eligible/calls 未饱和，且弱一致快照没有出现 sampled 大于 eligible。只计数模式在 eligible 非零时可以报告有效的 0% 实际样本比例；空窗口必须报告 unavailable。
- 直方图分位数只有在桶计数总和与样本 count 完全一致时才可用。Record 在桶更新与 count 更新之间被并发 Snapshot 观察到时，快照仍然是合法弱一致快照，但不输出伪精确分位数。
- 阶段耗时外推同样要求 sampled calls 不大于 eligible calls；违反关系说明当前弱一致快照不能支撑估算。
- Soak 对 write/flush/build/compaction 分别输出采样范围和混合间隔状态，避免只披露写延迟的 sampling scope。
- Metrics overhead 基准对每种模式输出 min/max、MAD、变异系数，并按相同 repeat 与 disabled 配对输出 overhead 中位数和范围。测量轮数不足以支持统计显著性检验时，不以 p-value 或置信区间作结论。

### 本轮修改后的验收条件

1. 零分母、计数饱和、sampled 大于 eligible、桶总和不等于 count 的数据必须被标记 unavailable，不得以 0 或某个桶边界伪装成有效结果。
2. overhead 基准同时保留逐轮原始数据、稳健离散度和同轮配对结果；性能判断必须参考中位数与离散程度，而非单轮最佳值。
3. 在新 HEAD 的 Linux GCC Release 全量 CTest、metrics 单元测试、metrics overhead、实际写入矩阵、Soak 和 Linux TSan 通过之前，本节代码修正不得登记为验证完成。
4. 当前校准数据表明即使 1/64 采样，单线程延迟成本仍约为 47.90%；不得将带观测的阶段延迟/吞吐混作生产无观测性能。


## 26. 2026-12-22 P1 剩余审查批次

本轮将剩余审查和测量贯通缺口合并处理，避免以单个字段或单个测试反复触发 CI。

- P1-1：Flush/Compaction 任务提交、开始、完成、排队等待、运行时间、当前 backlog、排队年龄和在途年龄同时出现在 Stats/Profile/`lsm.pending`；窗口累计与结束时瞬时 gauge 分开解释。
- P1-2：Flush/Compaction 锁等待与持有分布保持独立；维护锁低频事件使用 1/1 采样，已在 CI #1515 的真实 Profile 中核对样本。
- P1-3/P1-4：Flush 的 builder/finish/sync/reader/MANIFEST/publish/reclaim，以及 Compaction 的 planning/input/merge/output/commit/reclaim 阶段分别保留；父子阶段与并行累计时间不得相加。
- P1-5：WAL generation/segment、durable boundary、失败封口和 obsolete 回收由 MANIFEST 跟踪状态、恢复完整性扫描与 WAL 生命周期测试交叉验证；现有 WAL 专项包含 55 个测试函数。
- P1-6：非空 WAL 恢复使用子进程写入并逐条 Sync 后异常退出，父进程重新打开，验证文件/字节/扫描记录/应用记录及逐条读回；不再将正常析构 Flush 后的 SST 读回当成 WAL replay 证明。
- P1-7：以核心路径的可解释性和实际诊断价值为验收目标。至少保证前台 Put/WAL durable boundary、MemTable、Flush、Compaction 的关键阶段具有明确的计数分母、采样信息、单位、时间边界和可用性状态，并能从 Stats/Profile/属性输出中读取；`WritePathStats` 其余内部阶段按实际诊断价值逐步补充，不要求所有字段在所有输出面板机械式全覆盖。
- 集成门禁：覆盖核心路径代表性阶段的采样分母、样本数、采样间隔、溢出和 unavailable 语义；同时检查任务 submitted/started/completed 闭合关系及 `lsm.pending` 队列属性。字段映射清单可作为回归审计工具，但字段数量或覆盖率本身不构成完成标准。

**验收纪律：** 当前 HEAD 的最新 CI 必须以本批完整提交 SHA 为准；Linux GCC、Linux TSan 任一编译/测试失败均不得标记 P1 完成。Windows 在开发阶段按约定跳过，合并主分支前补跑整体 Windows 测试。


## 27. 计时分片 TLS 缓存与 Put 热路径减负（2026-12-22）

### 本轮审计结论

- #1521 诊断归档中，20,000 次 256B Put、5 轮交错中位数显示：仅启用热路径计数相对统计关闭，1/4 writer 分别增加 35.27%/25.02%；1/64 分别增加 40.52%/26.23%。全采样分别增加 219.34%/99.03%。
- 1/64 相比仅计数只额外增加约 5.25/1.21 个百分点，说明主要成本不在 steady_clock 采样，而在每次 eligible 事件的计数分片定位和更新。
- 代码审计发现：正常 SkipList Put 快路径在 DB 层有约 11 个阶段计时点（另有写延迟直方图）；每条记录进入 MemTable 后还会执行 key encode、shard lock、SkipList search/create/link/accounting、Arena allocate 等微阶段观测。每个独立计数器原先都要经过 directory 指针和 slot 分片指针两次 acquire load。
- AtomicStats 中 puts、user_write_bytes 等全局原子计数也仍在成功写入路径更新；它们与阶段计时分片定位是不同的成本来源，后续 A/B 需要分离归因，不得将所有开销归因于单一原因。

### 本轮实现

- AtomicDurationCounter 和 AtomicLatencyHistogram 为每个对象分配全局唯一 cache key。
- 每个线程按 Shard 类型维护 512 项直接映射 TLS 缓存，命中时直接返回该线程已绑定的分片指针，跳过 directory/slot 两次 acquire load。
- 缓存冲突或首次访问仍走原目录分配/查找；缓存只是定位加速，不改变分片、饱和计数、采样序号、快照或 overflow 语义。
- 唯一 key 防止对象销毁后同一内存地址被复用时误命中旧分片。生产者线程退出时 TLS 缓存自然销毁；计数器析构前停止并 join 生产者的生命周期要求保持不变。
- 单次线程最多为 DurationCounter/Histogram 各持有 512 个轻量缓存项；实际只有被访问的项写入分片指针。超过直接映射容量会产生冲突回退，不影响正确性。

### 新增测试与验收

- 600 个计数器交替访问两轮，覆盖 512 项缓存冲突与回退，逐对象验证 eligible/calls/total_ns，防止串写。
- placement-new 在同一地址销毁并重建 DurationCounter 与 Histogram，并让新旧 key 命中同一直接映射槽，验证不会复用旧分片。
- 新 HEAD 必须重新通过 Linux GCC Release 全量构建/CTest、Linux TSan；metrics overhead、实际写入矩阵、Soak 均使用同一 SHA 归档。
- 性能验收以 5 轮交错配对中位数和 MAD/CV 为准：若 1/64 或仅计数模式没有稳定下降，或任何计数、采样、overflow、TSan 测试失败，回退该缓存优化。
- 不改变 collect_write_path_stats、采样默认值、WAL/MANIFEST 持久化和恢复语义；Windows 仍按开发阶段约定暂跳过，合并前补跑。


## 28. 性能 A/B 必须同 runner、同硬件（2026-12-22）

- 对比 84546f9 与 57661d7 两份已有归档时发现 runner 硬件发生变化：前者 Intel Xeon Platinum 8370C，后者 AMD EPYC 7763。即使 CPU 数量、Ubuntu 和内核相同，也不能把跨微架构的 ns/op 差值归因于 TLS 分片缓存。
- 因此这两份历史数据只保留为各自运行的诊断记录，不作为优化收益/回退判据。
- 首次同 runner A/B（CI #1523）虽运行成功，但事后核对提交差异发现其比较对象是 57661d7 与仅修改 CI/文档的 0b4b112；两端生产代码相同。该次运行只验证了 A/B 工作流能构建、执行和归档，不构成 TLS 缓存优化的性能证据。
- 正确比较对象固定为优化前 `84546f9c246b92ab6af0cab05bb793314c18f9b3` 与优化后 `57661d7dd048d15c34ec9d896efe73fc4b8634e6`。CI 获取完整历史并按固定 SHA 构建，不再使用会随新增提交漂移的 `HEAD^` 相对引用；五轮交错运行，每个版本每轮内部执行 5 次测量。
- 每轮轮换先后顺序，记录 baseline/head SHA 与完整日志。按同轮配对中位数、MAD 和各模式相对 disabled 的增量判定；不以单次绝对吞吐或跨 runner 历史数据决策。


## 29. 全量测量口径审计与纠错（2026-12-22）

### 审计范围与总原则

本轮对写入、读放大、MemTable、WAL、WriteBatch、并发、持久化代理、I/O 核算、Soak、写路径阶段剖析及跨引擎对比的测量程序进行逐项源代码审查。修正目标不是让输出更好看，而是防止错误的计时边界、分母、采样数、分位数或失败处理改变结论。

统一要求：

1. 计时使用 \`steady_clock\`；线程创建、键和值构造、预热、数据库初始化、显式 Flush/Compact 必须明确标注在计时窗口内或外。
2. 任何测量窗口都核验实际操作数、成功数和统计计数增量；计数器回退不能饱和成 0 后继续当作有效样本。
3. p50/p95/p99 使用 nearest-rank（\`ceil(p*N)-1\`），不能用 \`floor(p*(N-1))\` 系统性低估尾部。
4. 采样间隔、采样相位、实际样本数、eligible 分母必须对应同一语义；未采样或分母为零时输出 unavailable，不伪报 0%。
5. 引擎逻辑 block reads、引擎逻辑写字节、进程 I/O 计数和物理设备写入必须分开命名；不可把代理探针等同真实 LSM 路径。

### 已实施的测量修正

- \`bench.cpp\`、\`bench_ab_rocksdb.cpp\`、\`bench_external_compare.cpp\`、\`bench_mt.cpp\`、\`bench_dual_sync.cpp\`、\`bench_disk_raw.cpp\`、\`bench_manifest_sync_probe.cpp\`、\`bench_amplification.cpp\` 的分位数统一为 nearest-rank。
- \`bench_read_amp.cpp\`：预填充后显式 Flush；固定随机键序列；预热；线程创建在计时外并通过 ready/start gate 同步；精确分配所有 key（含余数）；逐 Get 校验值；核验 Get、block-read、block-read-bytes 和 cache lookup/hit/miss 增量；报告逻辑 block reads/bytes per Get，明确不等同物理 I/O；before/after Compact 使用相同查询工作集。
- \`bench_read_scale.cpp\`：明确测量稳定 SST 布局下的 Get 并发伸缩，不再暗示测量 immutable memtable 堆积；统一预热；3 轮；线程创建在计时外；精确覆盖全部 key；核验值与 Get 计数。
- \`bench_range_rt_read.cpp\`：命中集只包含删除区间外的存活键，miss 集使用预生成不存在键；修正删除百分比的整数区间计算；Get 前预热；3 轮；校验命中值/NotFound/Get 计数；Flush、Compact、键构造和目录清理在计时外；DB 先析构再删除目录。
- \`bench_memtable.cpp\`：重复键的期望值和期望 sequence 均按最后一次写入构建；不再把“seq 在合法范围内”误判为版本正确。
- \`bench_amplification.cpp\`：1/32 采样改为每 32 次操作窗口末尾采样；样本容量与实际样本数一致；p99 nearest-rank；核验 Get 数、block-read bytes 和 filter 计数单调性；FPR 只使用 read 阶段计数增量；目录字节统计出错时整轮失败。
- \`bench_write_contention.cpp\`：补充偶数样本正确中位数、MAD、CV 和同 repeat 配对的 instrumentation overhead；采样/错误统计不再只输出单次中位数。
- \`bench_metrics_overhead.cpp\`：累计计数器先验证单调再求差；Put calls/successes/failures 和采样 eligible/sample 增量必须一致。
- \`bench_write_path_profile.cpp\`：修正吞吐计时窗口标签。Put wall time 不包含尾部 Flush/Compact；阶段剖析快照覆盖 Put + Flush + Compact。增加 Put 总数核验。
- \`bench_io_account.cpp\`：写线程创建在计时外；用 ready/start gate 定义纯 Put 写窗口；OS 写字节窗口从 DB 初始化完成后开始；检查 OS 计数单调和 Put 计数；引擎逻辑写总量不再称作 disk_total；Windows 与 Linux 进程 I/O 指标分别命名；Windows 276.4 MiB/s 参考值不再套用到 Linux；无 compaction conflict candidates 时比例输出 unavailable。
- \`bench_wb.cpp\`：每线程精确分配总记录数（含余数）；DB::Write 失败使测量失败且不重试失败批；核验 puts 增量；payload 吞吐按固定 9B key + 25B value 计算。
- \`bench_wal_probe.cpp\`：key 预构造、线程创建在计时外、精确成功数核验、验证 WAL sequence 唯一且连续、WAL 析构后再删除目录，并限制总记录数防止验证数组过量分配。
- \`bench_mpsc_seq_probe.cpp\`：Node 计时前预分配，避免每次 CAS 伴随 new；线程启动在计时外；核验序号完整性，修复原探针的节点泄漏/分配成本混入问题。
- \`bench_write_l1.cpp\`：key 预构造、同步起跑、核验 DB puts 增量和错误数；限制总负载规模。
- \`bench_slow_state.cpp\`：短写循环、EINTR、每窗精确字节数、最终不足整窗处理、Sync/Close/删除错误检查；吞吐以每窗实际字节/(Write+Sync wall time) 计算；样本不足两窗时不输出早晚衰减结论。
- \`bench_fsync_batch_probe.cpp\`、\`bench_manifest_sync_probe.cpp\`：短写和 I/O 错误检查；A/B 顺序交错；多轮统计 median/MAD/CV；MANIFEST 代理 p95/p99 使用 nearest-rank；明确标注为文件系统代理，不等同引擎内部路径。
- \`bench_flush_breakdown.cpp\)：增加有效参数范围检查，报告 mean/median/MAD/CV，避免偶数样本使用上中位数冒充中位数。
- \`lsm_soak.cpp\`：Histogram 累计桶/计数器回退显式 unavailable；采样窗口非正数和累计计数器回退记录 measurement_error 并使 Soak 失败，不再将回退静默折算成零增量。

### 明确保留的口径边界

- \`bench_disk_raw\`、\`bench_fsync_batch_probe\`、\`bench_manifest_sync_probe\` 是操作系统/文件系统代理探针，不等同真实 LSM 的 WAL、SST、MANIFEST 或 compaction 代码路径。
- \`block_reads\` / \`block_read_bytes\` 是引擎逻辑 block 读取统计，不可直接称为物理磁盘读取。
- \`bench_io_account\` 的 WAL 逻辑字节按 WAL v2 的 8B 外层头 + 19B payload 头 + key + value 推算；引擎逻辑写总量与 OS 进程 I/O 计数不是同一口径。
- \`bench.cpp\`、\`bench_mt.cpp\`、\`bench_wb.cpp\`、\`bench_l1\` 等单轮诊断结果不能替代多轮同机 A/B；只有明确报告 repeats、样本数和离散度的结果才可作为性能验收证据。
- Soak 的阶段计时组件可能重叠，必须按 \`overlapping_components_not_additive\` 解释，禁止把阶段时间简单相加。

### 验证状态

- 本节记录的是源代码修正与静态口径审查，不代表 CI 或性能结果已通过。
- 本轮合并后必须执行 Linux GCC Release 全量构建/CTest、Linux TSan、bench smoke 与 artifact 核查。
- Windows 专属探针和 Windows 编译仍按开发阶段约定暂跳过；合并主分支前必须补齐 Windows MSVC 整体测试。
- 固定 SHA 的同 runner TLS-cache A/B 必须确认日志中 baseline 为 \`84546f9c246b92ab6af0cab05bb793314c18f9b3\`、cached 为 \`57661d7dd048d15c34ec9d896efe73fc4b8634e6\`。任何 SHA 不符、构建失败、样本数不符或计数校验失败均不得发布性能结论。


## 30. 2026-12-22 全量审查：估算耗时可用性与热路径重构入口

### 已确认并修复的测量缺陷

- DB::GetProperty("lsm.write-path") 原先调用普通 GetStats()，该路径产生 weakly-consistent DurationSnapshot；EstimatedTotalNsAvailable() 明确要求 quiescent snapshot，因此所有估算累计值在属性输出中实际为 0。
- 原属性同时输出 *_estimated_total_ns，却没有输出可用性状态。监控端无法区分“真实零耗时”和“当前快照不允许外推”，违反第 4.3 节三态/缺失值要求，也会让 P1-7 的 93 项阶段数据产生错误解释。
- 修复后：每个阶段同时输出 *_estimated_total_ns_available 和 *_estimated_total_ns；仅在可用时输出估算值，否则 0 只作为兼容占位，并由 available=0 明确标识。三项锁持有估算字段采用同样规则。Stats 结构中的六项快捷 _ns 值也只在对应 DurationSnapshot 可外推时赋值；普通快照的 0 必须与对应 snapshot 的可用性一起解释。
- GetStats() 不会为了生成指标而暂停写线程；没有放宽 quiescent 要求，没有把 weak snapshot 伪装成静止快照，也没有改变任何写入、WAL、MANIFEST、Flush 或 Compaction 行为。

### 审查证据与边界

- include/lsm/metrics.h：核对分片/TLS 缓存、eligible 与 sample 分母、饱和标志、弱一致 Snapshot、quiescent Snapshot 和 nearest-rank 桶边界；TLS 缓存只改变分片定位，不改变采样相位或分片归属。
- src/db.cpp / include/lsm/db.h：核对 WriteInternal 的背压→WAL→MemTable→完成水位/读视图路径、93 项阶段快照汇总、lsm.write-path 与 lsm.pending 输出；确认普通 GetStats 是弱一致快照，不能用于事务/持久性判定。
- src/wal.cpp / include/lsm/wal.h：核对 legacy ticket 与 CAS leader/follower 的等待分段、Append/Flush/Sync 与 durable-boundary 的重叠定义；各等待阶段 inclusive，不得相加。
- src/version_set.cpp / include/lsm/version_set.h：核对 MANIFEST Append+Sync 后发布 Version 的顺序、失败后 commit-state-uncertain 粘滞状态，以及 FileMeta 新增范围字段的值初始化/恢复赋值。
- tests/test_metrics_integration.cpp：现有集成测试覆盖 93 项阶段属性、任务 submitted/started/completed 闭合、真实后台 Flush/Compaction 阶段和 pending 属性；本次增加普通弱一致属性快照的估算可用性断言。
- benchmarks/bench_metrics_overhead.cpp / benchmarks/bench_write_path_profile.cpp / benchmarks/lsm_soak.cpp：核对计时窗口、计数增量、采样比例、回退/溢出处理及 Put 与尾部 Flush/Compact 窗口边界。历史 A/B 中硬件不同或两端生产代码相同的样本不作为优化收益证据。

### 进入库代码重构的测量依据

- 已归档的测量扰动基线（20,000 次 256B Put、5 轮交错中位数）显示：单线程关闭统计 616.1 ns/op，仅计数 866.9 ns/op（+40.71%），1/64 为 911.2 ns/op（+47.90%）；四线程分别为 1,220.7、1,369.6（+12.20%）、1,490.7 ns/op（+22.12%）。这些是观测扰动数据，不是当前 HEAD 的生产性能结论。
- 已有历史审计指出 MemTable Add + mutex 约占写路径 2.7%；因此不以“改成 CAS/无锁 SkipList”作为默认方向。后续优化先用 collect_write_path_stats=false 的真实 DB 基准定位，再对单一候选做同 runner、固定 SHA、交错多轮 A/B。
- 当前最值得先复核的候选是写成功路径上的全局 AtomicStats 更新、阶段计时点的 eligible 计数/分片查找成本，以及 WAL CAS 完成等待/批次组装；是否重构由关闭插桩基线与独立代理测量共同决定，不能把观测代码自身开销误判为产品路径瓶颈。

### 本批验证状态

- 源码审查与修改：完成；GetProperty 弱一致估算状态缺失已修正。
- 编译/测试：待针对性 Linux GCC 构建与 metrics integration 测试；本批不运行完整性能矩阵，不触发 Soak、全量 A/B 或 Windows 测试。
- 性能重构：进入 P2 前的基线复核/候选筛选；当前没有新增性能收益结论。
- 仍需在当前 SHA 上单独完成的验收：Linux GCC 编译 + metrics_integration；其余全量 correctness/TSan 按功能改动批次安排，性能矩阵仅在有明确单变量假设时触发。

## 31. 2026-12-22 CI 成本门禁

- 原 ci.yml 在每次 correctness 分支 push 时，除 Linux GCC 全量构建/CTest 和 TSan 外，还默认执行完整 metrics overhead、实际写入矩阵、WAL-CAS 多组 A/B、Flush builder 多轮 A/B、结构 A/B 和持续 Soak。该默认行为与“修复编译/测量口径问题不应触发完整性能测试”的迭代要求冲突。
- 已将长时性能矩阵改为 workflow_dispatch 显式 opt-in：新增 run_performance（默认 false）；仅手动启用时运行写路径诊断、重复 A/B、CAS/Flush 结构比较及持续 Soak。默认 push 仍保留 Linux GCC 全量构建、CTest、quick smoke、短 profile smoke 和 Linux TSan。
- run_windows 仍按既有约定仅在合并前手动启用；开发期不触发 Windows。
- 该门禁从本次策略提交后的新 push 生效；此前已启动的旧 workflow 不会因修改 YAML 自动缩减其正在执行的步骤。
- 性能 A/B 只在存在明确单变量假设、固定 baseline/head SHA、同 runner/硬件及足够重复轮次时手动启用；编译警告和小型测量修复只跑对应构建/测试，不触发长性能矩阵。

## 32. 2026-12-22 CI 条件表达式复核

- 对第 31 节的性能矩阵 opt-in 修改进行二次 YAML 审查时，发现 Same-runner parent-vs-HEAD metrics overhead A/B 步骤存在两个同级 `if:` 键：一个限制 `run_performance`，另一个限制 correctness 分支。重复映射键不能可靠表达逻辑 AND，且可能导致 GitHub Actions workflow 校验失败。
- 已合并为单个条件：`inputs.run_performance == true && startsWith(github.ref, 'refs/heads/correctness/')`，保留“显式启用长性能矩阵”与“仅 correctness 分支执行 parent-vs-HEAD A/B”两个限制。
- 静态复核当前工作流文本：相邻重复 `if:` 条件数为 0；该步骤的组合条件存在。仍需等待修正后的 push workflow 完成，才能将 workflow 语法/执行状态标记为 CI 已验证。
- 旧 run #1533 由门禁修正前的 workflow 生成，后续 push 触发分支 concurrency 后该 run 最终以 cancelled 结束；Linux GCC 全量构建、CTest、quick smoke、短 profile smoke 和 TSan 均已通过。metrics overhead 校准与节点归因诊断已完成；same-runner A/B 仅完成两组完整配对并在第三组中途取消，不能作为验收结论；实际 DB 矩阵及后续 WAL-CAS/Flush/Soak 步骤均跳过。

## 33. 2026-12-22 Linux 诊断运行结果与证据边界

### 运行身份

- workflow run：#1533（run id 51006725771），head SHA `f9f88c426b983fb32334dbc70ad9824018fcf312`。
- 环境：Ubuntu 26.04.1、GCC 15.2.0、Linux x86_64、4 vCPU Intel Xeon Platinum 8573C、ext4；构建类型 Release。
- 运行最终状态：cancelled。Linux GCC 构建、CTest、quick smoke、2 秒 profile smoke、write-path node attribution、metrics overhead calibration 均成功；Linux TSan 成功；same-runner A/B 在两组完整配对后中断；实际 DB write matrix、CAS/Flush A/B 和 Soak 未执行。

### 已完成的有效诊断数据

- write-path profile：4 threads × 5,000 puts、20,000 次 128B value Put，关闭 WAL sync，collect_write_path_stats 以 1/64 采样。Put 计时窗口 0.080s，20,000 成功、0 失败，约 250,477 Put/s；后续完整 stage-profile 窗口覆盖 Put + Flush + Compact，共 15 Flush、7 Compaction。Flush submitted/started/completed=15/15/15；Compaction=10/10/10；窗口结束 backlog=0/0。该吞吐为单次诊断运行，不能作为多轮性能验收。
- 统计开销校准（每模式 5 repeats，median）：单线程 disabled=890.1 ns/op、hot counters=1,249.8 ns/op、1/64=1,301.8 ns/op、1/1=3,171.3 ns/op；四线程 disabled=1,380.6 ns/op、hot counters=1,689.1 ns/op、1/64=1,723.3 ns/op、1/1=2,893.8 ns/op。相对 disabled 的非配对中位数增幅分别约为：单线程 +40.4%/+46.3%/+256.3%，四线程 +22.3%/+24.8%/+109.6%。这些数据再次说明 1/64 与全量采样不能用于生产吞吐报告。
- WAL-CAS 阶段诊断：CAS_writer_completion_wait=2,876.40 ns/write；wal_append_inclusive=3,676.88 ns/write；WritableFile Append=383.47 ns/write；Flush=21.96 ns/write；Sync=1,016.21 ns/write；completion_spin_iterations=49.8494/write；completion_yields=1.7168/write；CAS leader contention=0.2069/write。completion wait 包含等待者等待和 leader 服务/I/O 的重叠区间，禁止与 Append/Sync 相加；本数据是 1/64 采样诊断值，不能直接推导 CPU 时间或收益。
- 本次诊断观察到 CAS node pool hits=0.9973/write、misses=0.0027/write；MPSC ticket reserve=84.22 ns/op、release link=36.85 ns/op、queue drain=362.56 ns/op、batch assemble=70.63 ns/op。上述阶段均按采样估算解释，且父子项可能 inclusive。

### A/B 完整性与后续决策

- metrics overhead 校准自身完成 5 repeats；但 same-runner parent-vs-HEAD A/B 的 baseline/head SHA 为历史 TLS-cache 对照（84546f9c... 与 57661d7d...），不是当前测量修复的代码对照；且仅两组完整配对，第三组中途取消。因此不得将其用于当前代码性能结论。
- 实际 DB write performance matrix 未运行，当前 HEAD 的关闭插桩正式吞吐基线仍缺失。CAS completion wait 虽是本次阶段值中较大的项目，但由于其 inclusive 定义、采样方式和缺少正式 A/B，现阶段只把它列为候选，不直接改动默认 spin budget 或 WAL leader/follower 算法。
- 下一轮应通过显式启用 run_performance 的 workflow_dispatch，先补齐当前 SHA 的正式 DB 基线，再执行 completion spin budget 的交错 A/B（0/250/1000/4000 等预算），每个配置固定 SHA、同 runner、足够配对轮数，校验 Put 数、错误数和恢复正确性。性能矩阵未完成前不提交 WAL 热路径策略变更。


## 29. 第二轮测量口径复核与编译警告清理（2026-12-22）

本节补充对实际基准源码和 CI 归档的复核结果。目标是避免“计数正确但测量窗口错配”“弱一致快照被当作零耗时”“估算字节被称为总写入量”等误导性输出。

### 本轮修正

- benchmarks/bench_read_scale.cpp：写入后显式 Flush + Compact，读测量期间关闭周期性维护并将 L0 自动触发阈值设到预计 flush 文件数以上；核验 L0、immutable 和 pending-compaction 状态。限制预计 flush 文件不超过 256，避免小 memtable 参数制造失控的 L0 文件数。读阶段前后计数使用静止快照。
- benchmarks/bench_read_amp.cpp：将自动 L0 Compaction 延后到 before-compact 测量结束之后；要求至少形成两个 L0 文件且 before-compact 阶段没有自动 Compaction；Compact 后核验 L0、immutable 和 pending-compaction 状态。小于两个 flush 文件的输入不再冒充读放大对照。
- benchmarks/bench_io_account.cpp：key 在计时前预构造；核验 Put 数和 user_write_bytes 与 workload 逐条计算值完全相等。WAL 字节明确命名为 record 格式估算，不再称作完整 WAL/磁盘写入总量；引擎核算只称为 WAL record + SST outputs 的 selected classes。Put-only 窗口只报告 WAL record 估算速率和进程写 I/O 速率，不再把 Put join 时可能仍在进行的后台 Flush/Compaction 弱快照并入完整引擎写入率。全生命周期统计单独覆盖 DB open、Put、Flush、Compact、Close。
- benchmarks/bench_write_contention.cpp：在可证明无后台轮转的模式下才请求 quiescent snapshot；存在预算式后台 WAL sync 的模式保留 weak snapshot。采样耗时在 weak snapshot 下输出 unavailable，而不是把默认零值显示成 0 ns/op；直方图百分位只在桶计数完整时输出。
- benchmarks/bench_metrics_overhead.cpp：在工作线程完成并且 Flush/Compact 排空后取得 quiescent snapshot；后台周期任务延后，采样比例只有在快照有效时才报告。
- benchmarks/bench_write_path_profile.cpp：duration 窗口必须满足静止快照、采样间隔一致、无混合采样、无溢出、计数单调且 sample/eligible 合法；计数回退不再被折算成零增量。直方图分位要求端点有效、桶计数单调且桶总数与样本数一致。baseline schema 升至 4，并把 CPU 型号、硬件线程数、编译器/版本、构建类型、OS 和架构纳入签名，禁止跨机器/编译配置复用基线。profile 显式关闭后台 WAL 预算刷盘，避免静止边界仍有后台 sync 生产者。
- benchmarks/bench_mt.cpp：弱一致或非静止的写路径阶段快照明确输出 N/A，不再把 0 ns 当成测量结果；写后显式 Compact，读阶段使用稳定 SST 布局。
- benchmarks/bench.cpp、bench_mt.cpp、bench_ab_rocksdb.cpp、bench_external_compare.cpp：延迟样本统一改用 steady_clock 纳秒精度，避免微秒截断造成大量 0 µs 或分位数台阶。
- benchmarks/bench_memtable.cpp：5 轮交错顺序，输出 median/MAD/CV；Get 计时区仅做命中与 sequence checksum，完整 value/type/sequence 校验移到计时外，仍严格验证重复键最新版本。

### 编译警告修复

Version::FileMeta 和 VersionEdit::FileMeta 新增元数据边界字段后，旧聚合初始化未显式初始化尾字段。现改为 FileMeta m{} 后逐字段赋值，并补齐 VersionEdit 的聚合初始化字段，消除 -Wmissing-field-initializers 的遗漏源。

### 结果解释边界

- bench_io_account 的 estimated_wal_record_bytes 仅按 WAL v2 record framing + key/value 推算，不包括 WAL 文件头、段元数据、MANIFEST/CURRENT 和其它文件系统元数据；selected-class amplification 不是完整设备写放大。
- process_write_bytes / WriteTransferCount 是进程级 OS I/O 口径，不等于设备物理写入字节；Put-only OS 窗口可能包含同时发生的后台 I/O。
- bench_mt 在不能证明阶段快照静止时，分段耗时必须显示 N/A；吞吐仍是 Put-only wall time，不得用 unavailable 的分段值补成 0。
- 纳秒计时分辨率不代表硬件测量精度；仍须报告重复轮数、样本数、离散度，并在同 runner/同硬件下做 A/B。

### 验证状态

- FileMeta 警告修复已进入分支。最新已完成的 TSan job 通过；GCC 全目标编译日志到达 98% 且没有发现 compiler warning，但该 job 被取消，不能视为完整 GCC CI 通过。
- 本节列出的基准修正尚待提交后的 Linux GCC Release 全量构建、CTest、TSan 和 benchmark smoke/artifact 验证。
- Windows MSVC 在开发阶段继续跳过；合并主分支前补做 Windows 整体测试。


## 30. 同步探针、批量写与 A/B harness 复核（2026-12-22）

### 本轮修正

- benchmarks/bench_dual_sync.cpp：sync=true 明确由 WriteOptions.sync 控制，全局/周期同步关闭；每轮用 WAL sync counter 验证 n 次 Put 恰好产生 n 次 WAL sync，sync=false 必须为 0。五轮交错执行 sync/async，输出逐轮配对中位数差和 median/MAD/CV。MAD 改为围绕中位数计算，不再误用均值中心。裸 pwrite+fsync 每轮写入长度与对应 WAL record framing + key/value 估算长度相同；只作为文件系统控制组。清理仅删除本轮唯一子目录，不删除用户指定的根目录。
- benchmarks/bench_disk_raw.cpp：Write+Sync 延迟样本改用 steady_clock 纳秒单位，避免微秒截断。
- benchmarks/bench_wb.cpp：固定格式 key 计时前预构造；限制总记录数以控制预构造内存；WriteBatch 预留实际 per-worker batch 容量；memtable 阈值高于本轮总负载，避免把非预期 flush 混入纯 WriteBatch 窗口。输出显式列出 sync_wal 的 budgeted-background 策略、10ms/1MiB 预算及单轮口径，不把它误称为每批严格 fsync。
- benchmarks/bench_write_path_profile.cpp：PROFILE-ENV 的 cpu_model 格式字段补齐，诊断元数据 schema 与 baseline schema 同步为 4。
- .github/workflows/ci.yml：同 runner TLS-cache A/B 使用完全相同的 bench_metrics_overhead.cpp harness；日志记录真实 HEAD SHA，而非硬编码缓存提交 SHA。若 HEAD 不包含缓存提交，或缓存提交之后存在任何 library source 变化，则显式 skip，避免把不同 benchmark harness 或不同库实现混成一个性能结论。

### 结果解释边界

- bench_dual_sync 的裸文件控制组只匹配估算 record 长度，不代表 LSM WAL/MANIFEST 写入路径；性能差值不可解释为“引擎额外 Sync 次数”的直接测量。
- bench_wb 的 sync_wal=1 是预算式后台刷盘（10ms/1MiB），不是每个 WriteBatch 返回前都严格 fsync；严格每批同步由 bench_dual_sync 的 WriteOptions.sync 探针单独测量。
- 同 runner A/B 必须同时固定 library revision、benchmark harness、编译配置和 runner。只要库源或 harness 不一致，就必须跳过或标记不可比较。

### 验证状态

- 上一批 f0d856b 的 Linux GCC Release 全量构建和 CTest 29/29 通过，Linux TSan 通过，Windows MSVC 按开发约定跳过。
- GCC 同时报告 1 条新格式警告：bench_write_path_profile.cpp 的 PROFILE-ENV 格式串缺少 cpu_model 占位符。本节修正了格式串与 schema 输出；该修正仍待下一轮 GCC/TSan CI 验证。
- 本节新增同步探针和 WriteBatch 基准修正也尚待 CI 编译及 smoke 验证。


## 31. 基准重复性、临时目录隔离与 smoke 覆盖（2026-12-22）

### 本轮修正

- benchmarks/bench_mpsc_seq_probe.cpp：CAS 吞吐探针支持可配置线程数/每线程操作数/轮数；默认 5 轮，每轮重新分配 Node、重建 tail，计时外验证序号区间完整且无重复/缺口，报告 median/MAD/CV。
- benchmarks/bench_write_l1.cpp：WAL+MemTable 并发 Put 探针默认 3 轮；key 只预构造一次，线程启动与 DB open 不计入 Put 窗口；每轮新 DB，要求 Put 数精确相等且 flush/compaction/immutable 计数不变；报告 median/MAD/CV。
- benchmarks/bench_dual_sync.cpp：单轮最大样本数收敛到 20,000，五轮合计上限 100,000 次 Put/fsync，避免误配置导致数百万次同步长时间阻塞。
- benchmarks/bench_wb.cpp：总记录数上限与 usage 同步为 20,000,000；禁用 WAL size rotation，确保本基准只测预构造 key 后的 WriteBatch/WAL 窗口；每个运行使用独立临时目录，输出 repeats=1 和预算式同步配置。
- benchmarks/bench_read_amp.cpp、bench_read_scale.cpp、bench_io_account.cpp、bench_disk_raw.cpp、bench_flush_breakdown.cpp、bench_fsync_batch_probe.cpp、bench_manifest_sync_probe.cpp：临时目录改为每次运行唯一名称，避免并行基准互删目录或互相污染数据。
- .github/workflows/ci.yml：新增 Linux measurement benchmark smoke，覆盖 dual-sync、WriteBatch、L1 Put、MPSC sequence、MemTable、read-scale、read-amp、I/O accounting 和 metrics-overhead；日志归档到 measurement-smoke.log。A/B 有效性检查同时覆盖 CMakeLists、cmake/ 和 CMakePresets.json，避免编译配置变化被误当成同配置对照。

### 结果解释边界

- bench_wb 明确是单轮（repeats=1）吞吐探针；它不提供跨轮离散度，不可单独作为性能回归/收益结论。
- bench_write_l1 与 bench_mpsc_seq_probe 的轮间 median/MAD/CV 是重复运行统计；它们仍是微基准，不代表完整 DB 端到端写入性能。
- 唯一临时目录只解决路径竞争，不会消除并发进程对 CPU、内存带宽和设备 I/O 的资源竞争；性能 A/B 仍应串行并使用同 runner。
- smoke 的通过只证明参数下路径可执行、计数不变量成立，不构成性能结论。

### 验证状态

- 前一批 a255209 的 Linux GCC Release 全量构建成功，CTest 29/29 通过，编译警告 0；Linux TSan 通过，编译警告 0；Windows MSVC 按开发阶段约定跳过。
- 本节新增重复性探针、临时目录隔离和 smoke workflow 尚待下一轮 CI 构建、CTest、TSan 与实际 smoke 执行验证。


## 32. 同步调用计数采集与缓存 A/B 归因修正（2026-12-22）

### 本轮发现与修正

- CI #1543 的新 smoke 首次运行在 dual-sync 探针失败：WriteOptions.sync=true 的实际 WAL sync counter 为 0，而期望为 10。原因不是 Put 没有执行同步，而是该探针没有启用 collect_write_path_stats，导致 WAL sync 计数未采集。现在显式启用同一统计配置覆盖 sync=true/false 两组，并输出 metrics_enabled=1；计数仍要求分别为 n/0。
- 同 runner A/B 的历史日志 #1523 标记 baseline_sha=57661d7、head_sha=0b4b112。两个 revision 都已经包含 TLS cache，故该日志不能用于证明 cache 相对无 cache 的性能收益；它只能说明同一库实现的重复运行波动与指标开销。不能把其中的 baseline/head 差值归因于 cache。
- 修正后的 A/B 改为分别 checkout 固定的 pre-cache commit 84546f9 与 cache commit 57661d7，两个 worktree 都覆盖同一份当前 bench_metrics_overhead.cpp，再分别 Release 构建并在同一 runner 上五轮交错运行。并且要求两 commit 之间 library source diff 严格只有 include/lsm/metrics.h，否则跳过，避免混入其它库改动。

### 历史指标开销（仅作为测量开销基线）

#1523 的 AMD EPYC 9V74 runner（4 个可见 CPU）上，五轮外层重复中位数显示，Put-only instrumentation 相对 disabled 的开销约为：

| writer 数 | counters-only | 1/64 sampling | full 1/1 sampling |
|---:|---:|---:|---:|
| 1 | 28.0% | 36.2% | 254.4% |
| 4 | 18.7% | 16.1% | 93.8% |

这些数值是指标系统自身的开销，不是 TLS cache 的收益。该 A/B 的两个 revision 都含 cache，不能据此评估 cache；准确 cache 对照须等待新的固定 revision A/B 结果。

### 验证状态

- #1543：Linux TSan 通过；Linux GCC 全目标构建无 compiler warning，CTest 29/29 通过，soak PASS；measurement smoke 在首个 dual-sync probe 因未启用统计采集而失败。此失败已定位并修复，后续 smoke 尚待重跑。
- 新版固定 revision 双 worktree A/B workflow 和 dual-sync 统计采集修复尚待 CI 验证。


## 34. 2026-12-22 剩余测量项全量复核与口径修正

### 审查边界与结构一致性

- 以 `a255209f3bc2872535519643cc88e9742cdcf9e6` 为本轮初始基线，并把期间进入分支的同步探针/A-B harness 修订（至 `89d799a03d58541d968c0a530a737fac885c7141`）纳入最终审查。交叉检查 Metrics 数据结构、DB::GetStats/GetProperty、WAL 统计、测试、CI measurement smoke，以及写路径、并发混合、放大、读布局、I/O、WriteBatch、Soak 和代理微基准。
- 自动比对 `WritePathStats` 声明、`DB::GetStats` 填充和 `lsm.write-path` 输出：93 项 `DurationSnapshot` 均有填充和属性映射；四项不同名称通过显式 inclusive 别名导出；`wal_batch_hist` 通过循环填充。未发现缺失的 duration 字段映射。
- 继续保留 weak/quiescent snapshot 边界：普通并发快照不用于正确性/持久性判断；阶段估算必须依赖静止端点、同采样配置、完整单调计数和无溢出。父子/并行阶段时间重叠时不能相加。

### 已确认并修复的测量缺陷

- `bench_mt` 混合阶段固定偶数索引 Put、奇数索引 Get，却按总索引每 64 次采样，导致 Get 样本为零。现在按每类操作各自 1/64 分层采样，保留合并分布，并额外报告 Put/Get 独立分位；运行时核对各自样本数，使用奇数操作数覆盖尾窗。
- `bench_ab_rocksdb` 混合阶段存在相同奇偶采样偏差。现在同一并发 helper 提供 mixed sampling 模式，每 128 个总索引采相邻的 Put/Get 各一次（每类 1/64），只对 mixed phase 启用，纯写/纯读采样不变。
- `bench_amplification` 之前把尾部 Flush 计入写吞吐窗口，却只对单次 Put 记录延迟；微秒分辨率会将短操作截断为零。现在 Put throughput 和每 32 次操作的 P99 样本使用同一个 Put-only 窗口，Flush 独立计时，延迟使用 steady_clock 纳秒并输出样本数/采样间隔。读吞吐/延迟标为 Get+校验窗口；CLI 严格解析并限制输入范围。
- `bench_read_scale` 及 `bench_read_amp` 原先把 Compact 后 L0 文件数必须严格为 0 当作静止布局条件。CI #1544 实际观测到 L0=1、pending bytes=0，且无后台 Compaction；单个不能再合并的 L0 文件不代表仍有维护任务。现在 ReadScale 允许这样的稳定残留文件，但每轮前后核对层级文件列表、Compaction 计数、pending 与 immutable 均不变化；ReadAmp 要求 Compact 实际减少 L0 文件、Compaction 计数推进、pending/immutable 清零，且每个 ReadPass 前后层级布局保持完全相同。
- `lsm.write-path` 的四项 histogram sampling ratio 原先从 weak snapshot 输出，但没有可用性位。现在 schema 升为 4，兼容保留旧 ratio 键；不可外推时 ratio 返回 0 且配套 `*_available=0`。集成测试覆盖四个字段的弱一致状态，避免监控端把弱快照比例误认成精确采样率。
- 全量 benchmark 格式串扫描发现 45 处双重转义换行，会将字面量 `\\n` 写进日志而不换行。已修正 `bench_mt`、`bench_amplification`、`bench_flush_breakdown`、`bench_io_account`、`bench_metrics_overhead`、`bench_read_amp`、`bench_read_scale`、`bench_wb`、`bench_write_contention`、`bench_write_path_profile` 和 `lsm_soak` 的 45 处日志换行；`ops_report.h` 中 JSON 字符串转义使用的 `\\n` 是正确行为，保持不变。
- 将奇数操作数 `bench_mt` 和 `bench_amplification` 小规模 smoke 并入现有 Linux `measurement-smoke` 步骤与 `measurement-smoke.log` artifact，不新增 job。ReadScale/ReadAmp 的静止布局检查也继续留在同一个 smoke 序列。

### 历史数据与生产语义边界

- WAL completion spin 统计已在前一修复中改为只累计真实 `CpuRelax()` 调用，yield 单独累计；旧版归档 `completion_spin_iterations` 仍是混合轮询次数，不能解释成 CPU-relax 次数或推断 CPU 时间。
- `bench_mt` 并发阶段的细分 duration 仍要求 quiescent snapshot；普通阶段快照仍按 N/A 处理，不放宽静止快照条件。
- 双同步控制组只匹配 WAL record 估算长度，是文件系统代理而不是完整 WAL/MANIFEST 路径；WriteBatch 的 sync_wal 预算式后台 Sync 与 WriteOptions.sync 严格每批同步保持不同语义。
- 本轮不修改 WAL Sync/durable boundary、MANIFEST commit、completion watermark、SuperVersion publication/reclamation、spin budget、MemTable 数据结构或生产写策略。未运行长性能 A/B，不据此宣称性能收益。

### 验证状态与前置失败解释

- CI #1544：Linux GCC 全目标构建成功、CTest 成功、quick tune 和 Soak profile smoke 成功，Linux TSan 成功；measurement smoke 中 dual-sync/WriteBatch/L1/MPSC/MemTable 通过，ReadScale 因“L0 必须为 0”的过严条件失败（实际 L0=1、pending=0）。本节修正的是该失败条件和剩余采样/导出缺陷；修正后的 CI 仍须完整通过后才能标记验收。
- Windows MSVC 开发期继续按既有约定跳过；合并主分支前补完整 Windows 测试。长性能矩阵保持 opt-in，不在本轮默认 smoke 中运行。


## 35. 2026-12-22 ReadAmp/ReadScale Compact 窗口复核

### CI #1545 失败定位

- Linux GCC 全目标构建、CTest、quick tune、Soak profile smoke 均通过；Linux TSan smoke 通过。新的 `measurement-smoke` 在 `bench_read_amp` 的 Compact 阶段失败，日志显示重开前 L0=3、`level0_trigger=4`，pending bytes=0，Compaction count=0。
- 根因不是 compaction 后遗留一个稳定 L0 文件，而是该输入根本低于当前自动/手动策略的 L0 触发线：`DB::Compact()` 被成功调用但未选中任何任务。此前新增的“必须证明 Compact 进展”断言正确识别了这个 no-op，不应将它弱化成允许虚假的 before/after 比较。

### 修正

- `bench_read_amp` 的 before-compact 阶段保留原阈值（高于这次实际 Flush 数），确保多 L0 文件不在测量前自动 Compaction；完成 before-compact 三轮读测后，显式关闭该 DB，再以相同 SST/WAL 目录重新打开，将 `level0_trigger` 调整为本轮预期 Flush 文件数（至少 2）。
- 新实例的 `bg_interval_ms` 仍为 3600000ms；打开后无写入、无 Flush 任务，手工调用 `DB::Compact()` 触发确定性前台 compaction，不与后台维护竞态。复核重开前 L0 数达到阈值、pending=0、immutable=0、compactions=0；Compact 后要求 L0 数减少、compactions 增加、pending/immutable 清零，之后 ReadPass 仍核对每轮完整层级文件列表/Flush/Compaction 状态不变。
- `bench_read_scale` 的目标是比较已经 Flush、稳定的多 L0 SST 布局下 Get 的并发伸缩，而非测量 L0→L1 compaction。其阈值故意高于 Flush 文件数，原先随后调用的 `Compact()` 是确定性的 no-op；现已删除该误导调用，并将输出明确标记为 `mode=flushed-multi-L0-SST`。读窗口继续要求完整层级布局、Flush/Compaction 计数、pending 与 immutable 不变。
- 两个基准都不再把“Compact 方法返回 OK”误读成“本轮确实执行了 Compaction”；只有 compaction 计数推进及布局变化能证明实际工作发生。

### 验证状态

- #1545：GCC build、CTest、quick tune、Soak profile 和 TSan 均通过；measurement smoke 因 ReadAmp 低于 L0 trigger 而失败。ReadScale 新稳定布局检查已通过。上述新修正尚待后续 Linux GCC/CTest/TSan/measurement-smoke 再验证。
- 本次不改生产 Compaction policy、自动触发阈值算法或公共 API；仅调整基准的阶段配置/实例边界和输出语义。Windows 仍在开发期跳过，长性能矩阵不运行。


## 36. 2026-12-22 ReadAmp unique_ptr 重开实现编译修复

- CI #1546 在 Linux GCC 全目标编译到 `bench_read_amp.cpp` 时，发现 include 被机械替换为 `#include "lsm/db->h"`。这是把栈对象改为 `unique_ptr` 时全文件替换 `db.` 产生的编辑错误，与 C++ API/Compact 运行逻辑无关。
- 已恢复为 `#include "lsm/db.h"`，并检查所有 include 行没有 `->` 或异常路径；DB 生命周期仍由两个 `std::make_unique<lsm::DB>` 实例和 `db.reset()` 明确隔离，成员调用均使用 `db->`，before/after 读测分别使用对应实例。
- CI #1546：Linux TSan build + smoke 成功；Linux GCC 因上述 include 错误在约 57% 全目标编译时失败，尚未运行 CTest/measurement-smoke。该提交修复后必须重新完整执行 Linux GCC/CTest/measurement-smoke；不能将 #1546 记为通过。


## 37. 2026-12-22 ReadAmp helper 引用语义修正

- CI #1547 在恢复 include 后继续编译，进一步指出 ReadAmp 的两个 helper（`ReadPass(lsm::DB&)`、`MeasureState(lsm::DB&)`）仍使用对象引用，但此前机械替换把这四处成员访问改成了 `db->`。主流程 `unique_ptr` 使用箭头正确，helper 的引用参数必须使用点运算符。
- 已按函数作用域恢复 helper 内的四处 `db.` 访问；主流程保留七处 `db->`；再次扫描没有不正确的 include 路径。没有改变 ReadAmp 阶段逻辑、阈值或窗口。
- #1547：Linux TSan build + smoke 成功；GCC 全目标构建因上述四处引用/指针运算符错配失败，未执行 CTest/measurement-smoke。修正后必须重新完整验证，不能将 #1547 记为通过。


## 38. 2026-12-22 ReadScale/ReadAmp Flush 通知唤醒边界修正

### CI #1548 失败定位

- Linux GCC 全目标构建、CTest、`lsm_tune quick smoke`、Soak profile smoke 均通过；Linux TSan build + smoke 通过。Measurement smoke 在 `bench_read_scale 10000 1000` 第一轮读测结束失败。
- 实际初始状态：L0=11、Flush=11、Compaction=0；读测后 L0=0、Compaction=1。根因是阈值公式 `ceil(total/mt_entries)+1` 得到 11，而 exact-multiple 写入在自动 MemTable 轮转后再显式 `Flush()`，实际会产出 11 个 L0 文件，刚好达到 `level0_trigger=11`。
- `bg_interval_ms=3600000` 不能阻止上述压缩：后台线程等待条件还包括 `flush_pending_`，Flush 通知会立即唤醒后台循环；周期间隔只限制无通知时的超时轮询。后台探测发现 L0 已达到触发线后，正常选择并执行 Compaction。这不是计数器错乱，也不是读线程触发压缩。

### 修正

- `bench_read_scale` 和 `bench_read_amp` 的 first/before-compact 阈值统一调整为 `max(4, ceil(total/memtable_entries)+2)`，为最终显式 Flush 可能额外产生的一个代际再留出一个完整阈值余量。
- 在正式读测前新增实际布局不变量：L0 文件数必须严格小于 `level0_trigger`，同时 pending bytes=0、immutable=0、compactions=0。若具体参数生成的实际文件数超过估算边界，基准应明确失败并打印 L0/trigger，而不能误把后台压缩后的布局当成预热完成。
- ReadScale 的实验语义仍是 flushed multi-L0 SST 并发 Get 伸缩，不执行 Compact；ReadAmp 则在 before-compact 对照读测后关闭 DB，重开时把阈值设置到当前 L0 文件数，再调用前台 Compact 验证确实发生了布局变化。两者目的不混淆。
- `bg_interval_ms` 保持长间隔，但文档/注释明确这不阻止 Flush notify 唤醒后台维护；稳定性由严格低于触发线的不变量保障，而不是依赖时间窗口侥幸通过。

### 验证状态

- #1548：GCC build、CTest、quick tune、Soak profile smoke 均通过，TSan 通过；measurement smoke 在 ReadScale 读测期间检测到 Compaction=1、L0 从 11 变为 0，按预期拒绝输出混合布局数据。ReadAmp 尚未在该轮执行（ReadScale 先失败即终止 shell）。
- 本节修正尚待后续 Linux GCC/CTest/TSan/完整 measurement-smoke 验证。不开启长性能矩阵、不运行 Windows。


## 39. 2026-12-22 读测窗口排除在途后台维护

### 审查发现

- 进一步核查 `DB::GetStats` 后确认，`Stats::compactions` 在 `DoCompaction` 成功完成/提交后才递增；它是已完成任务计数，不是正在执行任务计数。
- 因此，仅比较 ReadScale/ReadAmp 读窗口前后的 `compactions`、层级文件列表和 pending bytes，仍不能排除一个尚未完成的 Compaction 正在执行并争用文件 I/O。类似地，仅比较 Flush 完成计数也不足以证明没有在途 Flush。

### 修正

- ReadScale 初始稳定布局要求 Flush/Compaction 队列 backlog 和 inflight 均为零；无 Compaction 已提交/启动；Flush 的 submitted/started 计数相等。每个 Get 窗口前后再次要求队列与 inflight 为零，并要求 Flush/Compaction submitted/started 计数保持在初始基线。
- ReadAmp 的每次 ReadPass 在窗口两端都检查 Flush/Compaction backlog 与 inflight 为零，并比较 submitted/started 计数。这样既能发现窗口开始前已有的在途任务，也能发现窗口内提交、启动并在结束前完成的任务。
- 原有层级布局、Get 计数、block I/O、Flush/Compaction 完成计数、pending bytes 和 immutable 条件全部保留。该修正只加强读基准的实验隔离，不更改 DB 后台调度策略或生产路径。

### 验证状态

- 源码修正已准备；#1549 已结束，下一次提交将与阈值边界修正合并。
- 新增在途任务隔离条件仍须经过后续 Linux GCC/CTest/TSan/measurement-smoke 验证。


## 40. 2026-12-22 ReadScale 阈值上界修正与 #1549 复核

### CI #1549 结果

- Linux GCC 全目标构建成功，CTest 成功，`lsm_tune quick smoke`、Soak write-path profile smoke 成功；Linux TSan build + smoke 成功。Windows 按开发期策略跳过。
- Measurement smoke 再次在 ReadScale 首个布局检查处停止。实测 `bench_read_scale 10000 1000` 得到 L0=12、Flush=12、pending=0、immutable=0、completed Compaction=0，而阈值公式 `ceil(10000/1000)+2` 也为 12。由于 Compaction 触发条件是 L0 文件数 `>= level0_trigger`，该布局已经达到触发线，不能作为稳定多 L0 读测布局。该次失败发生在 ReadPass 前，ReadAmp、MT 奇数采样和放大系数 smoke 尚未执行。
- 因此 #1549 证明 `+2` 仍不足；不能继续用估算 Flush 数推断实际 L0 文件数上限。

### 修正

- ReadScale CLI 已把估算 Flush 数限制为 256；ReadAmp 的总条目上限为 10,000,000、MemTable 固定 400,000。两个实验的最大实际 L0 输出都远低于 512。before-compact 阶段统一使用 `level0_trigger=512`，明确隔离自动 Compaction；ReadAmp 的第二阶段仍把阈值设为当前实际 L0 文件数，以验证真实前台 Compact。
- 进一步确认 `Stats::compactions` 只在 Compaction 成功完成/提交后递增。读测前后仅比较该计数无法排除尚未完成的任务。ReadScale 初始布局与每个窗口、ReadAmp 每个 ReadPass 现在还检查 Flush/Compaction backlog、inflight、submitted/started 和 completed 计数；任何任务排队、在途、窗口内新提交/启动或未完成都会使该测量无效。
- 保留层级文件列表、Get 计数、block I/O、Flush/Compaction 完成计数、pending bytes 和 immutable 条件，不放宽原有正确性断言。所有改动仅作用于基准配置与测量隔离，不改变生产 Compaction policy。

### 验证状态

- #1549：GCC build、CTest、quick smoke、Soak smoke、TSan 全部通过；measurement smoke 因 L0=12 恰好达到 trigger=12 而按预期拒绝读测，不能记为通过。
- 固定 512 阈值与后台任务隔离检查已准备，尚待提交和完整 Linux CI 验证；ReadAmp、MT、放大 smoke 尚未在 #1549 中执行。


## 41. 2026-12-22 区分后台 Compaction no-op 调度与真实压缩

### CI #1550 失败定位

- Linux GCC 全目标构建、CTest、quick tune、Soak profile smoke 和 Linux TSan 均通过；measurement smoke 在 ReadScale 初始稳定布局检查失败。
- 日志实际布局：L0=10、trigger=512、pending=0、immutable=0、Flush backlog/inflight=0、Compaction backlog/inflight=0、已完成 Compaction=0；Flush worker completed/submitted=10/10，Compaction scheduler completed/submitted=10/10。
- 根因是后台每次 Flush 通知唤醒后会执行 Compaction 策略探测，并可能投递一个 worker；当 L0 未达触发线时，worker 调用 `CompactLocked` 后无实际任务，完成计数仍会增加。ReadScale 初始条件把 `compaction_tasks_submitted/started` 必须为 0，错误地将“历史 no-op 探测 worker 已完成”视为实际 Compaction。

### 修正

- 保留严格的实际工作条件：`compactions==0`、pending bytes=0、immutable=0、队列 backlog=0、inflight=0、L0 低于触发阈值。
- 对历史 worker 计数改为要求 `started==submitted` 且 scheduler completed==submitted，证明所有已投递任务都已运行完成；不再要求计数必须为零。已完成的 no-op 策略探测不会触碰 SST 文件，不应被当作实际压缩。
- 读窗口期间仍要求 submitted/started/scheduler completed 计数保持在初始基线，且 before/after 的 queue/inflight 都为零，因此任何在计时期间新投递、开始或执行中的维护任务仍会使本轮数据作废。
- ReadAmp 的 `ReadPass` 已按相同原则检查 before/after task counter 增量与 backlog/inflight；本修正只调整 ReadScale 的初始历史计数门禁。

### 验证状态

- #1550：GCC build、CTest、quick tune、Soak smoke、TSan 均通过；measurement smoke 在 ReadScale 初始布局因 10 个已完成的 no-op Compaction worker 被错误要求为零而失败。ReadAmp、MT mixed sampling、amplification smoke 尚未执行（ReadScale 首个基准失败即终止序列）。
- 本节修正尚待后续 Linux GCC/CTest/TSan/完整 measurement-smoke 验证。


## 42. 2026-12-22 ReadAmp 调度任务起止计数闭合

### 审查发现

- Stats 中 `scheduler_flush_tasks` / `scheduler_compaction_tasks` 是完成任务数；`*_tasks_submitted` 是成功提交队列的任务数，`*_tasks_started` 是 worker 开始执行的任务数。队列/backlog 和 inflight 是瞬时状态，三个累计计数用于证明每个已提交 worker 是否已启动并完成。
- ReadScale 最新提交（#1551 基线）已正确要求 `submitted == started == completed`，并保留 backlog/inflight=0；实际 compaction 计数仍单独检查。
- ReadAmp 原有 ReadPass 检查了 submitted/started 计数的窗口不变、completed==submitted 与 backlog/inflight=0，但未明确检查 `submitted==started`。此外 before-compact、reopen 后 pre-compact 和 post-compact 三个边界也应显式证明没有尚未启动或尚未完成的 scheduler worker。

### 修正

- ReadAmp 的每个 ReadPass 前后分别要求 Flush 与 Compaction 的 `submitted == started == completed`；同时要求 backlog/inflight=0，计数窗口增量为零，层级文件列表、Flush 和实际 Compaction 计数不变。
- before-compact 多 L0 布局、reopen 后显式 Compact 前、Compact 完成后三个检查点也统一验证三个累计计数闭合及 backlog/inflight=0。实际 Compact 仍必须证明实际 compaction 计数增加和 L0 文件数减少；no-op scheduler 完成数不能代替实际工作证明。
- 不要求调度任务累计值为零，因为已经完成的历史 no-op 策略探测不代表读窗口仍有维护活动；只要求所有任务闭合且测试窗口内不发生新的调度活动。

### 验证状态

- #1550：GCC 全目标构建、CTest 29/29、quick tune、Soak profile、TSan 通过；measurement smoke 因 ReadScale 对历史 no-op scheduler 任务的零计数要求失败。
- #1551 基线的 ReadScale 计数修复已通过完整 workflow；本节 ReadAmp 补强仍待本轮最终提交及 Linux 验证。

## 43. 2026-12-22 读并发基准移除成功路径共享原子计数

### 审查发现

- `bench_read_scale` 和 `bench_read_amp::ReadPass` 的 worker 在每次成功 Get 后都执行同一个全局 `hits.fetch_add(1, relaxed)`。这会让所有读线程在同一缓存行上进行 RMW 竞争；被测吞吐因此混入验证计数器争用，线程数越多，测量偏差越严重。
- 该计数器只用于每轮结束后验证命中数，完全没有必要放在每次 Get 的成功热路径上。读取错误本身较少，但原实现也将错误计数放在共享 atomic 中。
- 同时发现 RocksDB A/B benchmark 的采样函数名为 `UsSince`，但实际返回 `duration_cast<nanoseconds>`；输出标签是 ns、数值本身正确，函数名容易诱发后续单位误用。

### 修正

- ReadScale 和 ReadAmp 改为每线程在栈上累计本地错误数，仅在线程结束时写入各自独占的 `thread_errors[t]` 槽位；join 后由主线程汇总。成功数由预期 Get 次数减去错误数计算，不再对每次成功 Get 执行共享原子 RMW。
- 启动屏障的 `ready` 仍使用 atomic，但它位于计时开始之前；错误计数仅在失败路径更新。计时窗口不再包含共享成功计数器的缓存行竞争。
- RocksDB A/B 的 `UsSince` 改名为 `NsSince`，实现继续使用纳秒计时，输出单位不变。
- ReadAmp 的读窗口及各阶段边界同时要求 Flush/Compaction `submitted == started == completed`，backlog/inflight 为零；实际 Compact 仍以真实 compaction 次数增量和 L0 文件减少作证。

### 验证状态

- 该改动随 #1552 的提交进入分支；#1552 暴露了 ReadAmp post-compact 条件分支缺少左花括号，GCC 在此之前未能完成全目标编译。
- 修复语法后，#1553 的 GCC 全目标构建、CTest 29/29、TSan 和完整 measurement-smoke 均通过；ReadScale/ReadAmp 的本地错误计数路径通过实际运行验证。


## 44. 2026-12-22 ReadAmp 热缓存误读与读线程原子争用修正

### CI #1551 日志审查发现

- #1551 的 GCC Release 全目标构建、CTest、quick tune、Soak profile、measurement smoke 和 Linux TSan 均通过。
- ReadScale：`L0_files=11`、`trigger=512`、`pending_bytes=0`、`compactions=0`，完成多线程读伸缩 smoke。
- ReadAmp：before-compact 与 after-compact 两组各 3 轮都成功，但日志显示两组均为 `cache_hit=100%`、`logical_block_reads/get=0`、`logical_block_bytes/get=0`。这意味着当前默认 block cache 将整个热工作集留在缓存中；该基准虽报告读吞吐，却没有观测到 SST block miss，不能用来比较读放大。
- ReadScale/ReadAmp 的 worker 还在每次成功 Get 后执行全局 `hits.fetch_add(1)`。这是所有读线程共享的 RMW 热点，会把缓存行争用混入 Get 并发曲线。

### 修正

- ReadAmp 显式将 `block_cache_capacity` 限制为 8MiB；最小输入至少 800001 个 100B value，工作集显著大于缓存，避免整个工作集全热驻留。
- ReadPass 每轮要求至少存在逻辑 block read、block bytes 和 block cache miss；若仍出现全热缓存（零 block read 或 miss），基准直接失败，不再把无效 RA 数值静默报告为 0。仍检查 `cache_lookups == cache_hits + cache_misses`。
- ReadScale 和 ReadAmp 将每次成功 Get 的共享 atomic hit 计数改为每线程本地错误计数；线程 join 后由主线程汇总，成功数按预期 Get 数减错误数计算。启动屏障 atomic 位于计时起点之前，错误计数只在失败路径更新。
- RocksDB A/B 的 `UsSince` 实际返回纳秒，已重命名为 `NsSince`，保持数值与输出单位不变。
- ReadAmp 的读窗口边界统一要求 Flush/Compaction `submitted == started == completed`，backlog/inflight 为零；实际 Compact 仍以真实 compaction 次数增量和 L0 文件减少作证。

### 历史数据边界与验证

- #1551 的 ReadAmp 0 block reads/Get 和 100% cache hit 数据仅能说明当前配置下的热缓存吞吐，不能作为读放大对比结论；历史值保留作诊断，不与新 8MiB 缓存结果直接比较。
- 该修正随 #1552 提交；#1553 的完整 measurement-smoke 已通过 ReadAmp 的 8MiB cache-miss 断言。before/after 两阶段均观测到非零 block reads、block bytes 和 cache misses；具体数值归档于 Section 46。断言保留，不因历史全热缓存 smoke 通过而删除。


## 45. 2026-12-22 ReadAmp post-compact 分支编译修复

- CI #1552：Linux TSan 目标构建与并发/快照/WAL/DB 数据完整性 smoke 通过；Linux GCC 全目标构建在 `bench_read_amp.cpp` 失败。
- 根因是给 post-compact 多条件 `if` 增加 backlog/inflight/task-counter 检查时，条件末尾误删左花括号。编译器在后续 `else` 报 expected `}`，其余变量未声明错误均为该括号缺失引起的级联诊断。
- 已恢复 `if (...) {`，保持原有失败分支日志与 `ok=false` 在大括号内、成功分支 `else` 与之配对；不改变 Compact 成功条件、计数口径、缓存容量、读延迟或生产代码。
- #1552 保持标记为失败（GCC 编译未通过），不能追认成通过。花括号修复后的提交 `532cb64582c8c1283975d7eebaed09c27e705b2d` 已由 #1553 完整验证：GCC 全目标构建、CTest 29/29、TSan 和 measurement-smoke 全部成功。详见 Section 46。


## 46. 2026-12-22 #1553 ReadAmp 实际 cache-miss smoke 验收

### CI 状态

- 固定提交：532cb64582c8c1283975d7eebaed09c27e705b2d。
- GitHub Actions #1553（run ID 51052309382）：Linux GCC 全目标构建 PASS；CTest 29/29 PASS；lsm_tune quick smoke PASS；Soak write-path profile smoke PASS；Linux TSan build + 并发/快照/WAL/DB 数据完整性 smoke PASS；完整 measurement benchmark smoke PASS。
- Windows MSVC 按开发期策略 skipped；所有长性能 A/B、调优矩阵和持续 Soak skipped。本轮没有正式性能 A/B。
- #1552 因 ReadAmp post-compact if 缺少左花括号导致 GCC 编译失败；该失败已单独保留为历史记录，修复后由 #1553 重新验证。

### ReadScale：缓存驻留读伸缩 smoke

- 输入 10,000 keys / MemTable entry threshold 1,000；初始布局 L0=12、trigger=512、Flush=12、pending=0、Compaction=0，所有读窗口维护任务检查通过。
- 1/2/4/8/16 线程各 3 轮，吞吐中位数分别为 2,016,486 / 2,365,319 / 3,250,580 / 2,883,216 / 2,949,272 Get/s；MAD 分别为 7,790 / 1,339 / 15,115 / 17,844 / 169,359。
- logical block reads/get 和 bytes/get 为 0.0000/0.0，属于预热后缓存驻留工作集；这组数据只用于检查缓存命中路径和并发测量程序，不代表冷读/设备 I/O 伸缩。

### ReadAmp：8MiB block cache 下的真实 miss 观测

- 输入 800,001 keys、2 readers、MemTable=400,000、block cache=8MiB；before-compact 布局 L0=3、trigger=512、pending=0、Compaction=0。
- before-compact 三轮读测中位数 545,938 Get/s（MAD=543，CV=0.26%），logical block reads/get=0.9436、logical block bytes/get=3,961.9、cache hit=8.122358%。block reads、bytes 和 cache misses 均非零，缓存 miss 断言通过。
- 重开第二阶段后，trigger=3；前台 Compact 成功耗时 0.322s，L0 从 3 减至 0、pending=0。after-compact 三轮读测中位数 520,681 Get/s（MAD=339，CV=0.16%），logical block reads/get=0.9437、logical block bytes/get=3,962.4、cache hit=8.106585%，同样有真实 block reads/cache misses。
- before/after 的吞吐差异不是性能提升/退化的因果结论：两阶段布局不同，缓存处于稳态但输入/读放大状态也不同；本结果用于验证读放大观测口径、缓存 miss 约束和实际 Compact 路径。

### 其它 measurement smoke

- MT mixed：1,028 operations（Put=516、Get=512、errors=0）；合并延迟样本 20，其中 Put=12、Get=8。合并 P50=2,530ns、P99=21,028ns；Put P50=3,752ns、P99=21,028ns；Get P50=1,454ns、P99=15,192ns。证明两类操作都进入样本分布。
- Amplification：四种配置均成功；每行 Put/Get 延迟各有 125 个样本，interval=32，P99 以 ns 报告，Flush 单独计时约 0.001s。各配置 smoke 吞吐/P99 仅作输出与口径验证：leveled Put=985,320 op/s、P99=613ns；size-tiered=997,536 op/s、P99=686ns；hybrid=978,166 op/s、P99=493,837ns；leveled+simd=684,138 op/s、P99=478,786ns。
- Soak profile smoke：load_flushes=6，errors=0、live_bad=0、reopen_bad=0、flush_coverage=PASS、RSS/handles=OK。
- dual-sync、WriteBatch、L1、MPSC、MemTable、I/O accounting、metrics overhead 依照 measurement-smoke 脚本顺序执行成功；shell 使用 set -euo pipefail，最终 PASS 代表该脚本序列内所有命令均成功退出。

### 结论与边界

- ReadAmp 从“全热 cache、零 block read”改为明确观测实际 block reads/bytes/cache misses；若以后配置使 cache 工作集重新完全命中，基准将 fail-closed，而不是输出一个貌似有效的零读放大值。
- ReadScale/ReadAmp 的成功路径共享 atomic RMW 已移除，改为每线程本地错误计数；RocksDB A/B 纳秒采样函数改名，避免单位误用。
- ReadScale/ReadAmp 读窗口期间仍要求维护队列/inflight 为空、提交/启动/完成计数保持闭合和基线不变；实际 Compact 仍以实际 compactions 增量与 L0 减少作证。
- 所有数据均为本轮 smoke 记录，不作为正式吞吐基线；尚未运行固定 SHA、同 runner、单变量的长性能 A/B。Windows 完整验证留待合并主分支前执行，PR #22 保持 Draft、未合并。


## 47. 2026-12-22 放大基准确保真实 Compaction 路径被测量

### #1551 / #1553 结果复核

- #1551 的 `bench_amplification 4000 4000` 四个配置均成功退出，但日志四行全部为 `compact_out=0`。
- 根因：每行 `memtable_entries=2000`，4,000 次 Put 只产生两个 Flush 输出；Leveled 的 `level0_trigger=4`、Tiered 的 L0 trigger=`min(tiered_fanout=4, level0_trigger=4)=4`，Hybrid L0 同样要求 4 个文件。因此测试最后的 `DB::Compact()` 虽返回 OK，却没有选中真实归并工作。旧报告的 WA 公式虽然写了 `flush_bytes + compaction_output_bytes`，实际却只观测 Flush，不代表 compaction write amplification。
- #1553 完成的 ReadAmp smoke 验证了 8MiB block cache miss 观测：before/after 三轮分别有 logical block reads/get 0.9436/0.9437、logical block bytes/get 3961.9/3962.4、cache hit 8.12%/8.11%，真实 block reads 与 cache misses 非零。ReadScale 的 0 block reads 是预热后缓存驻留伸缩用例，不作冷读/设备 I/O 结论。

### 修正

- `bench_amplification` 每行将 `memtable_entries` 动态设为 `max(100, ceil(keys/4))`，CLI 的 keys 下限调整为 400，使最小输入能产生至少四代 MemTable；仍保留 1MiB memtable byte threshold、256KiB SST、L0 trigger/fanout=4 和每行独立目录。更大的工作集可以产生更多代，允许多轮归并。运行时还检查 `measured_flushes >= 4`，避免只依靠配置推测文件数量。
- 写入前记录维护计数基线；完成 Put 和显式 Flush 后，使用有界 30s quiescence wait，要求 Flush/Compaction 队列、inflight、pending bytes 和 immutable 全清零，且 `submitted == started == scheduler_completed`。同时要求真实 compaction 次数与 compaction output bytes 均超过写入前基线。若策略只返回成功但实际无工作，基准 fail-closed，不再输出伪有效 WA。
- maintenance drain 单独计时并输出，明确不是 Put 吞吐、Put P99 或 Get RA；另输出 `measured_flushes`、实际测得 compaction 次数和读前 compaction 输出字节。最终 `SST_WA` 仍使用最终静止 Stats 的 `(flush_bytes + compaction_output_bytes)/user_write_bytes`。
- Get 读窗口在维护完全排空后开始，窗口前后检查层级文件、Flush/Compaction 完成计数、pending、backlog/inflight 和 scheduler task counts 不变，避免 compaction I/O 混入 RA。新增 cache lookup/hit/miss 增量和 `lookups == hits + misses` 守恒核对，RA 分子仍只使用读阶段同步逻辑块读取数。
- 手工最终 `DB::Compact()` 返回后再次核对 compaction counters 不回退，布局和所有维护任务保持 quiescent。

### 验证边界

- 本轮源代码修正集中在 `benchmarks/bench_amplification.cpp`；当前分支上的修正提交后，将由默认 Linux GCC/CTest/TSan/measurement-smoke 重新验证。默认 smoke `lsm_bench_amp 4000 4000` 要求四行均有至少四次 Flush、真实 compaction 次数和非零归并输出字节；若任何策略没有真实工作，测试将明确失败。
- #1553：GCC 全目标构建、CTest 29/29、quick tune、Soak profile、Linux TSan 和完整 measurement smoke 均通过；该轮旧放大基准的 `compact_out=0` 数值只用于识别本节缺陷，不作 compaction WA 结论。
- 不改变生产 Compaction policy、L0 trigger、MemTable 默认值、WAL 持久化顺序或公共 API；仅修正 benchmark 的负载规模、维护排空和统计窗口。没有运行长性能 A/B，不能据此宣称性能收益。Windows 完整验证留待合并主分支前执行，PR #22 保持 Draft。


## 48. 2026-12-22 WriteL1 热路径、预热读伸缩与 FPR 探针修正

### #1554 / #1555 结果复核

- #1555（SHA `b050abeec7f7b6431371746b621fc5b4d895b3e6`）：Linux GCC 全目标构建、CTest 29/29、quick tune、Soak profile、measurement-smoke 全部通过；Linux TSan build + smoke 通过；Windows 按开发期策略 skipped。
- #1554 的 amplification 四行均真实执行 1 次 Compaction，输出字节约 94.9KB、93.1KB、92.5KB、95.4KB，证明 Section 47 的四 Flush/真实 compaction 强制条件有效。
- 但 #1554 的 FPR 仍有两行 unavailable、一行仅 7 次 Bloom 决策。原因是 miss 键使用 `miss-<n>` 前缀，可能落在 SST 的 key range 外部，在进入 TableReader Bloom filter 前就被文件范围判断排除。此类查询虽返回 NotFound，却没有形成 Bloom FPR 样本，不能把 unavailable/极少样本的 FPR 当作滤波器效果。

### 修正

- Amplification 的 Put/Get 延迟仍为每 32 次操作采一个样本，但只有样本操作才调用 `steady_clock::now()`；非样本操作不再承担无用时钟读取。Put 的计时窗口继续包含格式化与 Put；Get 窗口只覆盖 Get 和结果校验。运行时检查样本数量分别严格等于 `floor(keys/32)` 和 `floor(reads/32)`。
- 键统一改为固定宽度排序形式 `k%08d`。10% miss 探针构造为 `k%08dx`，使它排序在对应真实键与下一个真实键之间，确保缺失键位于 SST key range 内，确实进入 Bloom 决策路径，而不是被文件范围检查提前排除。
- FPR 分母仍严格为 `false_positives + bloom_rejects`，并新增探针覆盖门槛：Bloom 决策数至少达到预期 miss 查询数的一半。样本不足时明确 fail-closed 并打印 rejects/false positives，不再输出貌似精确的 FPR。
- Flush/Compaction 排空同时要求 L0 文件数严格低于 `level0_trigger`；读阶段前后继续比较层级文件、Flush/Compaction、Flush/Compaction 输出字节、cache/filter counters、队列/inflight 和 scheduler 工单计数，保证 RA/FPR 不包含后台维护 I/O。
- 读窗口后移除额外的 `DB::Compact()`；因为读前已经要求维护完全排空，重复 Compact 既没有必要，也会把读阶段后的额外归并混进最终 WA/SA 统计。最终放大值使用读阶段之后确认不变的静止快照。
- ReadScale 明确标为 `mode=prewarmed-cache`，并报告 cache lookups/Get 与 cache hit 百分比。它的 0 block reads/Get 是预热后缓存驻留读伸缩，不是冷读/设备 I/O 测量；报告同时给出 cache 指标，避免单独看到零读放大而误解。
- WriteL1 删除每次成功 Put 执行的共享 `successes.fetch_add`；成功数由 DB 的 `puts` 统计 delta 精确核对，失败计数仍只在失败路径更新，避免验证器在每次 Put 上制造额外缓存行争用。

### 验证状态

- #1554：GCC 全目标构建、CTest、quick smoke、Soak profile、TSan、完整 measurement-smoke 均通过；四个放大配置各有 125 个 Put/Get latency samples，但 Bloom miss 探针覆盖不足（两行 unavailable、一行 7 决策），该轮 FPR 不能作结论。
- #1555：GCC 全目标构建、CTest、quick smoke、Soak profile、TSan、完整 measurement-smoke 均通过；实际 measured_flushes=4/4/5/4、measured_compactions=1/1/1/1、measured_compact_out 非零，确认写放大真实覆盖 Compaction。该轮仍是旧的 per-op Clock 和 range-external miss probe，故不作为新 FPR 采样和低扰动时钟修正的验证。
- 本节源码修正待提交并由下一轮 Linux GCC/CTest/TSan/完整 measurement-smoke 验证。未运行长性能 A/B，不据 smoke 数据宣称性能收益；PR #22 继续 Draft，不合并主分支。Windows 完整验证留待合并前执行。


## 49. 2026-12-22 WAL Append 与 RangeTombstone 点查测量修正

### 审查发现

- `bench_wal_probe` 在每次成功 `WAL::Append` 后执行共享 `successes.fetch_add(1)`。该探针目标是测 WAL Append 并发吞吐，额外的全局缓存行 RMW 会成为并发热点，污染被测吞吐；固定临时目录 `temp/wal_probe` 也会使并行执行的探针互相删除/覆盖数据。
- `bench_range_rt_read` 原来的 miss keys 全部使用 `zzz` 前缀，位于被删除 `key[lo,hi)` 区间之外；baseline 和 range-tombstone 两阶段测到的是普通 absent-key miss，并没有真正对被 RangeDelete 删除的键做读测。该问题使“range tombstone point-read amplification”标签与测量对象不一致。
- RangeTombstone 读测窗口此前使用弱一致 `GetStats()`，没有验证 Flush/Compaction 队列和 inflight 为空，也没有验证层级文件与调度器累计计数保持静止。
- RangeTombstone 基准此前会先 `remove_all(dir)` 再用传入路径创建 DB；显式传入路径时可能递归清理用户指定的整个目录，目录生命周期不安全。默认 block cache 为 256MiB，而小规模 smoke 工作集很容易完全驻留缓存，不能观察 SST block miss。

### 修正

- `bench_wal_probe` 改为每个 worker 只更新自己独占的本地成功/失败计数槽，线程 join 后由主线程聚合；成功 Append 热路径不再执行共享计数 atomic RMW。WAL probe 临时目录改用 steady-clock nonce 隔离并行运行，并采用严格整数参数解析；总 Append 数限制为 1,000 万，控制序列数组、key 列表和去重 bitmap 的峰值内存。
- `bench_range_rt_read` 分别预构造 survivors、待删除 range keys 和范围之外的 absent-control keys。Baseline 对同一 range keys 测 live-hit；执行 `DeleteRange([lo,hi)) + Flush + Compact` 后，对完全相同的 range keys 测 deleted-range NotFound；外部 absent keys 仍作为独立对照。
- RangeTombstone 三类 Get 测量均采用 quiescent stats 快照；每轮核验 Get 增量、block/cache 计数守恒、level_files/Flush/Compaction 计数不变、backlog/inflight=0 和 `submitted == started == scheduler_completed`。删除阶段必须观测实际 compaction 次数及 compaction output bytes 增长，否则不报告“已压缩 tombstone”结果。
- RangeTombstone 显式将 block cache 设为 4MiB；survivor-hit 控制组每轮必须产生非零逻辑 SST block reads 与 bytes，否则 fail-closed，不把全热 cache 吞吐当成有效读放大数据。CLI 要求 survivor value payload 至少 8MiB，确保工作集不会小于 cache；CI smoke 使用 300,000 个 64B value、删除 50%（survivor payload 约 9.2MiB），给 4MiB block cache 留出足够余量触发真实 block miss；输出实际 cache 容量。CLI 参数采用严格解析；第五个参数明确为父目录，只在父目录下创建唯一子目录并仅清理该子目录，不删除用户传入的父目录。
- 将 WAL Append probe 和 RangeTombstone 读基准加入已有 Linux `measurement-smoke` 步骤，不新增 job；保持 Windows 开发期跳过和长性能矩阵 opt-in。

### 验证状态

- #1557（提交 `db6ff54b15fd78c60f06af8441fe5a72aef38040`）：Linux GCC 全目标构建、CTest、quick smoke、Soak profile、measurement-smoke 和 TSan 全部通过；WAL probe 为 2,000 Append、success=2,000、errors=0、sequence_invalid=0、duplicates_or_gaps=0。
- #1557 的 RangeTombstone 语义 smoke 已验证：删除前同一 range keys 均为 live hit，DeleteRange 后同一 keys 均为 NotFound；删除 5,000/10,000 keys，实际 compactions 由 1 增至 2，compaction output bytes=1,585,653。目录父路径隔离与 quiescent task/layout checks 均通过。
- 但 #1557 的 Range smoke 工作集仅 10,000×64B，baseline 与删除后 survivor/range 查询均为 100% cache hit、logical block reads/get=0。该轮只能证明 tombstone 语义和计数边界，不能作为实际 SST block-read 观测。现进一步把 cache 固定为 4MiB，要求 survivor-hit 控制组必须发生 block read，并把 smoke 工作集增加到 300,000×64B；该补强尚待新 SHA 完整验证。
- 本节最终代码和 smoke 参数待提交/验证；需以提交 SHA 的 Linux GCC/CTest/TSan/measurement-smoke 全通过后才能验收。
- 原 RangeTombstone 历史 miss 数据并非被删除区间查询，不能用于 tombstone lookup 影响结论；历史值只保留作普通 absent-key 对照诊断。
- 本轮不改变 RangeDelete、WAL、MemTable、Flush 或 Compaction 生产实现，不宣称性能收益；仅修正测量对象、静止性、热路径扰动和目录隔离。


## 50. 2026-12-22 RangeTombstone 访问顺序与 SlowState 工具隔离

### 审查发现

- RangeTombstone 点查基准使用同一查询集合比较删除前后的 live-hit/miss，但集合按 key 排序顺序扫描，易产生顺序局部性，不能充分代表点查询的随机访问模式。
- \`bench_slow_state\` 使用固定 \`temp/lsm_slow_state\` 目录，启动时递归删除；多个慢态探针并行运行会互相覆盖/删除。CLI 使用 \`strtoull(..., nullptr, 10)\`，无法拒绝尾随垃圾字符或可靠诊断数值溢出；打开失败等早退路径也可能留下空目录。
- \`bench_slow_state\` 已有 CMake 目标 \`lsm_bench_slow_state\`，但之前未有小型 CI smoke 验证临时目录和分块同步生命周期。

### 修正

- RangeTombstone 的 survivor、range-key 和 absent-control 三个查询向量使用固定种子 \`0x5eed\` 确定性 shuffle；同一批已打乱的 vector 在 DeleteRange 前后原样复用，确保访问顺序可复现且 A/B 工作负载严格相同。
- \`bench_slow_state\` 改用严格十进制整数解析（拒绝空值、非数字尾缀、符号和溢出），临时目录改为 steady-clock nonce 并通过 \`create_directory\` 独占创建。
- 用 RAII 临时目录守卫覆盖文件打开失败、写入/Sync 失败和正常完成路径；只清理本次唯一子目录，不删除固定共享目录。
- 将 \`lsm_bench_slow_state 4 2 64\` 加入既有 Linux measurement-smoke：总量 4MiB、每窗 2MiB、64KiB block；只验证两窗写入/Sync/Close/cleanup，不运行默认 2GiB 长时间设备慢态实验。

### 验证状态

- #1559 对 `589cb39`：Linux GCC 全目标构建、回归测试、`lsm_tune quick smoke`、Soak profile smoke 和 Linux TSan build + smoke 均 PASS；完整 measurement-smoke 在 ReadScale 初始布局静止性检查处 FAIL（L0=10、Flush submitted/started/completed=10/10/9、inflight=1）。因此 #1559 不是完整 CI 通过，也不能验收其 WAL/Range 目录加固。
- 本节 random-order、SlowState RAII/CLI 和 4MiB smoke 尚待提交；需要后续同一 SHA 的 Linux GCC/CTest/TSan/measurement-smoke 全通过后才能验收。
- Windows 长测仍保留到合并前；本轮没有运行长性能 A/B，也不据此宣称性能收益。


## 51. 2026-12-22 全部测量工具集中审查与目录/静止性统一

### 审查基线与发现

- 本节基于分支提交 `65d3bd66c4401d63325124b69efe62cdbfee64a4`；该提交已包含 RangeTombstone 查询顺序确定性 shuffle、SlowState 严格参数解析/独占目录/RAII，以及 SlowState 小型 Linux measurement-smoke。上述修改保留，不在本节重复覆盖。
- 对 benchmark 工具、profile、Soak、指标开销基准、主读写基准和 A/B 探针进行横向检查，发现多处临时目录实现仍各自拼接时间戳、先 `remove_all` 再创建，或只在正常退出时清理；用户指定父目录下也存在时间戳碰撞后接管/清理已有子目录的风险。
- #1559 日志已确认 ReadScale 的失败是异步维护任务完成计数发布竞态，而非 Get 数据校验错误：Flush 返回时仍有 1 个 inflight task，scheduler completion 从 9/10 追到 10/10 后才形成静止布局。基准应等待有界静止状态，不能放宽静止性断言。

### 集中修正

- 新增 `benchmarks/bench_temp_dir.h`，统一实现规范化父路径、拒绝根目录、独占创建、碰撞重试和 RAII 清理；碰撞时绝不删除或接管已有目录。
- 将统一目录工具用于主 benchmark、MT benchmark、RocksDB A/B、external compare、WriteBatch、WriteL1、write-contention、write-path profile、metrics-overhead、ReadScale、ReadAmp、I/O accounting、Flush breakdown、MANIFEST sync、disk-raw、amplification、dual-sync 与 fsync-batch 探针。
- 主 benchmark/MT 的用户指定 db-root 仅作为父目录；只清理本次独占创建的子目录。write-path profile 仅在自动分配临时 DB 路径时取得清理所有权，用户显式路径仍要求为空且不会被接管。
- ReadScale 和 ReadAmp 在 Flush 后等待后台 Flush/Compaction 队列、inflight 与 submitted/started/completed 计数闭合，最多等待 30 秒；ReadAmp 在 Compact 后同样等待静止。超时明确 FAIL 并输出各阶段计数。
- ReadScale/ReadAmp 的静止等待在测量窗口外执行，不纳入 Get 吞吐或延迟；既有布局、Get 数、cache/block 计数守恒检查保持不变。
- 静止轮询使用普通弱一致 `GetStats()`；只有确认维护队列与 inflight 全部静止后，调用方才使用 `GetStats(true)` 获取最终 quiescent snapshot，避免在后台生产者仍运行时错误声明静止快照。

### 影响文件

- 新增：`benchmarks/bench_temp_dir.h`
- 更新：`benchmarks/bench.cpp`、`benchmarks/bench_mt.cpp`、`benchmarks/bench_ab_rocksdb.cpp`、`benchmarks/bench_amplification.cpp`、`benchmarks/bench_dual_sync.cpp`、`benchmarks/bench_disk_raw.cpp`、`benchmarks/bench_external_compare.cpp`、`benchmarks/bench_flush_breakdown.cpp`、`benchmarks/bench_fsync_batch_probe.cpp`、`benchmarks/bench_io_account.cpp`、`benchmarks/bench_manifest_sync_probe.cpp`、`benchmarks/bench_metrics_overhead.cpp`、`benchmarks/bench_read_amp.cpp`、`benchmarks/bench_read_scale.cpp`、`benchmarks/bench_wb.cpp`、`benchmarks/bench_write_contention.cpp`、`benchmarks/bench_write_l1.cpp`、`benchmarks/bench_write_path_profile.cpp`。

### 验证边界

- 最新提交 `e629b869e5f366c9af07396aef614431eba5b3c6` 的 CI #1564（Run ID `51068002457`）已通过 Linux GCC 全目标构建、29 项 CTest、Tune Quick Smoke、Soak Write-path Smoke、Measurement Smoke 与 Linux TSan；Windows MSVC 按开发期策略跳过。
- ReadScale/ReadAmp 静止等待、benchmark 独占临时目录、SlowState/RangeTombstone smoke、Soak/Tune 目录所有权和参数解析，均包含在该 SHA 的验证范围内。
- 未运行长性能 A/B、CAS 调优矩阵和持续 Soak；这些不属于本轮功能/测量可运行性验收，也不据此宣称性能收益。


## 52. 2026-12-22 Soak/Tune 目录所有权与参数解析补审

### 审查发现

- `lsm_soak` 默认使用固定 `/tmp/lsm_soak_db`（Windows 也使用固定名称），启动时无条件 `remove_all(cfg.dir)`；显式 `--dir` 同样会被递归删除。并行 Soak、上次取消后残留数据或用户误传路径都可能导致数据丢失。
- Soak 的 `--seconds`、`--threads`、`--read-pct`、`--sample-secs` 使用 `atoi`，`--keys`、`--vmin`、`--vmax` 使用未检查尾随字符/溢出的 `strtoull`；`LSM_SOAK_COMPACT_THREADS` 和 `LSM_SOAK_FLUSH_THREADS` 也静默忽略非法输入。
- `lsm_tune` 的轮次路径由 run_id/seq 拼接后先 `remove_all`，在用户指定 db-root 下仍存在极小概率碰撞误删。
- Soak CI smoke 使用固定 `/tmp/lsm_soak_ci`，若前次 run 被取消并留下目录，后续 run 可能冲突或覆盖。

### 集中修正

- 扩展 `bench_temp_dir.h`：增加精确路径的独占创建函数；已有文件/目录、符号链接碰撞或根目录路径均拒绝接管；临时目录守卫增加 `Release()`，供 `--keep` 保留现场。
- Soak 默认 DB 目录改为系统临时目录下独占创建的唯一目录；显式 `--dir` 必须是本次可独占创建的新目录，若路径已存在则 fail-closed，不再递归清理用户已有目录。
- Soak 使用 RAII 管理目录：普通模式在所有返回路径清理本次目录；`--keep` 在创建后立即释放清理所有权，失败时也保留现场。
- Soak 的 CLI 十进制整数和线程环境变量改为 `from_chars` 严格解析，拒绝尾随垃圾、符号不匹配、溢出和越界线程数；线程数限制为 1..256，采样间隔保留 0..1,000,000 的既有语义。
- Tune 每轮改为在 db-root 下独占创建唯一子目录，不再预先 `remove_all` 时间戳目录。
- Soak CI smoke 的 `--dir` 改为带 `GITHUB_RUN_ID` 与 `GITHUB_RUN_ATTEMPT` 的 runner 临时路径，避免取消残留与并发 run 互相干扰。

### 验证边界

- 已由 CI #1564 / SHA `e629b869e5f366c9af07396aef614431eba5b3c6` 验证：Soak Write-path Smoke、Tune Quick Smoke、Measurement Smoke、Linux GCC 全目标构建、29 项 CTest 和 Linux TSan 均 PASS。
- 显式 Soak `--dir` 的安全语义收紧为“路径必须不存在”；已有目录即使为空也拒绝，避免把目录所有权和清理责任混淆。用户需要选择一个新的 DB 路径。
- `--keep` 保留本次运行目录；普通模式只清理本次成功创建的目录。没有修改库的 WAL、Flush、Compaction 或持久化行为，也没有运行长性能 A/B。


## 53. 2026-12-22 Soak Profile Smoke 的真实 Compaction 覆盖门禁

### 审查发现

- 默认 CI 的 `lsm_soak write-path profile smoke` 仅运行 2 秒、128 个 key，使用生产默认 MemTable/Level-0 参数。短 smoke 可能只有极少 Flush，尾部 `DB::Compact()` 即使返回 OK 也可能没有选中真实归并工作。
- 原 Soak 结果只对负载阶段自动 Flush 设置了可选最低数量门禁；没有对应的 Compaction 次数和输出字节门禁。因而 profile 报告可能呈现“PASS”，却没有覆盖 Compaction merge/output 阶段。
- 仅检查 `Compact()` 返回状态不能证明执行了 Compaction；历史 ReadAmp 已出现过成功返回但未选中任务的 no-op，必须检查真实计数和输出字节增量。

### 集中修正

- 增加可选环境变量 `LSM_SOAK_MIN_COMPACTIONS`，严格复用无符号整数解析；默认 0 保持普通 Soak 的既有行为。
- 在开库后记录本次运行起始 quiescent Stats；所有负载线程 join、尾部 Flush/Compact 返回后记录结束 quiescent Stats。
- 当配置最低 Compaction 数时，必须同时满足本次 `compactions` 增量达到门槛、`compaction_output_bytes` 增量大于 0，以及 `compaction_merge_pipeline`、`compaction_output_build` 两个阶段的 eligible 计数均有增长；所有累计计数必须单调，否则 `compaction_coverage=FAIL` 并使 Soak 总结果失败。这里检查 eligible 而不强求 sampled calls，避免小工作集因 1/N 采样相位恰好未命中而误报无覆盖。
- CI 的短 profile smoke 使用专用诊断配置：MemTable 64 entries / 64KiB、L0 trigger=2、负载期至少 2 次 Flush、整个运行至少 1 次真实 Compaction。该配置仅作用于 smoke 进程，不改变库默认参数。
- 最终报告同时输出 compactions 增量、最低要求、compaction output bytes 增量和覆盖状态，避免只凭 API 返回值宣称阶段已测。

### 验证边界

- CI #1564 / SHA `e629b869e5f366c9af07396aef614431eba5b3c6` 已通过 Linux GCC 全目标构建、29 项 CTest、Tune Quick Smoke、Soak profile smoke、Measurement Smoke 和 Linux TSan。
- Soak profile 的实测门禁输出：`compactions=315`、`compaction_output_bytes=271614945`、`merge_eligible=315`、`output_build_eligible=34390`、`compaction_coverage=PASS`；Soak 汇总 `errors=0 live_bad=0 reopen_bad=0`、`flush_coverage=PASS`，总结果 PASS。
- 不运行长性能 A/B，不更改 WAL/Flush/Compaction 生产策略，不修改 Windows 工作流入口；Windows 开发期继续跳过。


## 54. 2026-12-22 实时采样可读性与吞吐分母明确化

### 审查发现

- Soak 的周期采样使用普通 `GetStats()`，属于弱一致快照。阶段耗时的 `sampled_ms_delta` 与 `calls_delta` 是实际观测值，但按 eligible/sample 外推的窗口总耗时必须保持 unavailable；不能为追求“有数字”而将弱一致快照伪装成 quiescent。
- 原输出有 sampled duration 与 sampled calls，用户需要手工相除才能得到采样事件平均耗时；缺少直接可读的采样平均值。
- `write_outcomes` 原先只输出 API calls/s，未同时展示成功请求/s 与成功 Put/s。Write API 请求数、成功请求数和成功写入条数是不同分母，不能混称写吞吐。

### 集中修正

- 为每个阶段窗口增加 `*_sampled_avg_us`：仅当样本数非零且样本计数/原始累计耗时未溢出时，以真实采样累计耗时除以真实采样数；它只代表 sampled-event average，不外推未采样事件。
- 保留 `*_ms_delta=unavailable` 的弱一致快照语义；`*_estimate_available=0` 不代表没有观测数据，需结合 sampled_ms、sampled_calls 和新增 sampled_avg_us 解读。
- `write_outcomes` 同时输出 calls/s、成功 API 请求/s、成功 Put ops/s，并列出 calls/success/failure/puts 的窗口增量；不在弱一致窗口中强行断言这些独立计数瞬时守恒。
- 不增加新的库端计时点、不改变采样策略、不增加锁或原子开销；仅改进 Soak 报告可读性。

### 验证状态

- CI #1565 / run `51070038843`（SHA `e5bb4874556661ea11ae4ac175100e99181fbbc5`）已通过 Linux GCC 全目标构建、CTest、Tune Quick Smoke、Soak profile smoke、Measurement Smoke 和 Linux TSan；Windows MSVC 按开发阶段约定跳过。
- Soak 实测：`write_outcomes` 窗口 `calls_delta=22288`、`success_delta=22284`、`failure_delta=0`、`puts_delta=22288`，对应 `calls_per_s=22268.21`、`success_requests_per_s=22264.22`、`put_ops_per_s=22268.21`。这些是该 smoke 窗口的观测值，不作为正式性能结论。
- Soak 后台覆盖：Flush `completed=699`（门槛 2）；Compaction `completed=327`、输出 `299352646` bytes、merge eligible `327`、output-build eligible `36021`；`flush_coverage=PASS`、`compaction_coverage=PASS`，最终 `errors=0 live_bad=0 reopen_bad=0`、`RESULT: PASS`。
- 日志已确认 `*_sampled_avg_us`、`success_requests_per_s`、`put_ops_per_s` 均有输出；无样本阶段显示 `unavailable`，普通弱一致快照的 estimated total 仍保持 unavailable。上述验证证明输出语义和 smoke 覆盖有效，不等同于长时间稳定性或正式性能 A/B 结论。


## 55. 2026-12-22 修正 Soak 写入吞吐指标的真实分母

### 审查发现

- 复核 `src/db.cpp` 的计数更新后发现，历史 `Stats::puts` 并非 Put 类型操作数：批次成功应用后按 `entries.size()` 增加，条目类型可能是 Put、Merge 或 Delete。
- 因而 Section 54 引入的 `put_ops_per_s` 命名不准确，不能解释为成功 Put-only 吞吐。将其作为 Put 吞吐发布会误导测量结论。
- `write_calls` / `write_successes` 统计 API 写请求及成功请求；`Stats::puts` 统计已应用写入条目，二者的分母不同。当前没有独立的按 Put 类型拆分的成功条目计数器。

### 集中修正

- Soak 报告将 `puts` 改名为 `write_entries`，窗口字段改为 `applied_write_entries_delta` 与 `applied_write_entries_per_s`；该指标包含成功应用的 Put/Merge/Delete 条目，不再声称是 Put-only 吞吐。
- 保留 `calls_per_s` 与 `success_requests_per_s`，分别表示 API 写请求速率和成功 API 写请求速率。
- CI Soak profile smoke 增加输出契约检查：必须出现成功请求速率、已应用写入条目速率和采样平均耗时；禁止旧的 `put_ops_per_s` 字段回归。
- 不为获取 Put-only 数字而增加热路径原子计数。若未来确有 Put 类型吞吐诊断需求，应单独设计低开销、语义明确的按类型计数器，并纳入测量开销校准。

### 验证状态

- 本节代码和 CI 契约随本次集中提交验证；以该提交 SHA 对应的 Linux GCC、CTest、Soak profile smoke、Measurement Smoke 和 Linux TSan 结果为准。Smoke 数值用于验证输出和分母语义，不作为正式性能结论。


## 56. 2026-12-23 修正 Compaction 静止等待中的快照语义

### 审查发现

- benchmarks/bench_amplification.cpp 的 WaitForCompactionQuiescence 原先在等待循环中调用 GetStats(true)。等待期间后台 Flush/Compaction 工单可能仍在运行，调用方尚未满足 quiescent snapshot 的前置条件。
- 该循环只需要读取队列、inflight、immutable、pending 与累计 Compaction 计数来判断是否静止，并不需要阶段耗时外推；使用 quiescent 快照既无必要，也会错误地把活动窗口标记为静止。
- 超时路径同样可能在后台工单仍运行时调用 GetStats(true)，存在相同问题。

### 集中修正

- 等待循环与超时路径统一改用普通 GetStats() 弱一致快照。队列/在途状态只作为轮询条件，不对活动中的阶段计时器作精确性声明。
- 保留原有静止条件：Flush/Compaction submitted、started、completed 闭合，队列和 inflight 归零，immutable/pending 归零，L0 低于触发阈值，并且实际 Compaction 次数与输出字节相对基线增长。
- 返回的快照保持弱一致语义；调用方若需要耗时外推，必须另行取得满足生产者静止前提的快照。本次不改变生产策略、后台调度、热路径计数或性能基准负载。

### 验证边界

- 本次修正需由新提交对应的 Linux GCC 构建、CTest、Soak/Measurement Smoke 与 Linux TSan 验证；在 CI 完成前不宣称已验证。
- 本轮仅修正一个确认存在的快照契约误用，不把普通弱一致快照升级为 quiescent，也不将 Smoke 结果解释为正式性能结论。


## 57. 2026-12-23 CI #1568 验证与快照调用点复核

### CI 验证结果

- CI #1568 / run `51166319721`，HEAD `926d3719a5a1e6806dca19ce0acb3b18332e39f5`：Linux GCC 全目标构建、CTest（29/29）、Tune Quick Smoke、Soak write-path profile smoke、Measurement Smoke、Linux TSan 全部 PASS；Windows MSVC 按开发阶段约定 SKIPPED。
- Soak smoke：2 秒窗口，写入 50,688 entries（约 25,044 entries/s）、读取 739,328 次（约 365,292 reads/s）；负载期 Flush completed=787（最低要求 2），Compaction completed=364（最低要求 1），Compaction 输出 387,319,326 bytes，merge eligible=364，output-build eligible=40,236；live/reopen 校验均为 128 keys、bad=0，errors=0，最终 RESULT=PASS。
- Soak 的 `write_outcomes` 窗口记录 calls=27,169、success=27,165、failure=0、applied entries=27,169。calls 在请求入口计数，success/failure 在请求完成后计数；并发窗口边界可能包含尚未完成的请求，因此独立增量不要求瞬时守恒，不能把差值 4 误判为失败。
- 测量开销 Smoke 使用 1,000 operations、3 repeats、1/4 writer threads。配对中位开销：1 线程 hot-path counters-only=31.47%、low 1/64=45.64%、full 1/1=321.54%；4 线程分别为 31.31%、51.21%、146.57%。样本规模很小，只作为采集开销风险提示，不构成正式性能结论，也不据此调整生产默认策略。
- Tune Quick Smoke：baseline=1,094,834 ops/s，tuned=1,135,168 ops/s，约 1.04x；该值为 quick smoke，不作为正式性能 A/B 结论。
- 本次昂贵性能 A/B、同 runner TLS-cache A/B 和持续 Flush Soak 均按工作流配置 SKIPPED；不能记为性能验证通过。长时间稳态、正式测量开销校准和 Windows 合并前验证仍待执行。

### GetStats(true) 快照调用点复核

- 复核了 DB 实现、指标实现/测试，以及主要 benchmark 的 `GetStats(true)` 调用边界。该接口只将各阶段计数器切换到 `SnapshotQuiescent()`，不会暂停或等待后台生产者；调用者必须保证 Record/MarkEligible 生产者在快照窗口内停止。
- ReadAmp、ReadScale、RangeTombstone Read 的读窗口在工作线程 join 前后取快照，并检查维护队列/inflight、任务提交/启动/完成计数及布局稳定性；ReadAmp/ReadScale 的 worker 快照在 worker join 后取得。
- MetricsOverhead、WritePathProfile、DualSync、WriteL1 等入口的阶段快照位于对应工作线程退出或维护阶段完成边界；WriteL1 通过大 MemTable、关闭 WAL 上限和维护计数门禁隔离后台 Flush/Compaction。
- Soak 起始快照位于负载线程创建前；结束快照位于负载线程 join、显式 Flush/Compact 后。Soak 运行中的周期采样仍明确使用弱一致快照，阶段总耗时外推保持 unavailable。
- Amplification 的 Compaction quiescence 轮询与超时路径已改为普通 `GetStats()`；轮询只判断队列/任务/布局状态，不再把活动维护窗口标记为 quiescent。其读阶段快照在维护静止后、Get 窗口边界取得。
- 本轮复核未发现新的、可由当前代码证实的 `GetStats(true)` 活动生产者竞态；因此没有为减少调用点而机械替换快照，也没有修改生产代码。后续若新增调用点，必须继续核验生产者边界，而不能仅凭后台线程空闲或队列深度为零推定静止。

### 后续待办

- 以更大 workload 和重复次数定向校准 instrumentation overhead；不触发无关的完整性能矩阵。
- 验证长时间 Soak 的后台积压、资源趋势和恢复正确性。
- 合并主分支前补充 Windows MSVC 整体测试。
- PR #22 继续保持 Draft/Open，不合并。


## 58. 2026-12-23 测量体系的可用性目标与验收标准

### 目标调整：服务于库设计和参数决策

本计划不以测量字段齐全、内部阶段全部覆盖或测量框架本身复杂为目标。测量体系的价值在于帮助开发者回答实际工程问题：当前瓶颈在哪里、优化付出了什么代价、方案是否真的更好、参数应如何选择。

后续实现、审查和验收统一遵循以下四项标准。四项标准是测量体系的完成依据，字段数量、内部阶段覆盖率和是否存在每一个微观计时点均不是独立验收目标。

### 标准一：能定位瓶颈

测量结果应足以识别主要限制来自前台写入路径、持久化边界、锁竞争、容量背压，还是后台 Flush/Compaction 能力不足。

最低需要能够结合以下信息进行判断：

- 前台：写入请求吞吐、成功请求吞吐、写入条目吞吐，以及有代表性的延迟分布。
- 写入路径：WAL append/durable boundary、MemTable 写入、关键锁等待和容量等待等主要阶段；阶段计时允许重叠，禁止将不可加总的父子阶段强行相加。
- 后台：Flush/Compaction 的提交、启动、完成、运行中和排队情况，必要时结合队列年龄、immutable MemTable、pending compaction bytes 与输出字节。
- 结果解释：区分“前台写入慢”和“后台处理跟不上导致前台受限”；不能仅凭某个阶段耗时较大就断言它是主瓶颈。

不要求为每个内部函数增加独立计时。只有当现有数据无法区分一个会影响设计选择的瓶颈时，才考虑增加新的观测点，并先评估其热路径开销。

### 标准二：能判断代价

测量结果必须让使用者知道性能数字的分母、单位、时间边界和有效性，避免把不同事件混成同一个吞吐或耗时指标。

- 明确区分 API 写请求数、成功请求数、已应用写入条目数和用户写入字节；Put/Merge/Delete 未单独计数时，不得把通用写入条目吞吐称为 Put-only 吞吐。
- 明确区分实际采样累计耗时、实际采样平均耗时和按采样比例估算的总耗时；估算不可用时必须显式标记 unavailable，不得把不可用的零值解释成真实零耗时。
- 明确区分 quiescent 快照与 weakly-consistent 快照。弱一致窗口中的独立计数器可能跨越不同事件边界，不强制要求瞬时守恒；不满足静止前提时不得伪造精确外推值。
- 写放大等比率必须说明分子、分母、单位和统计窗口；输入/输出字节、用户写入字节和元数据/同步开销不得混用。
- 测量开销本身必须受到关注。只有当 instrumentation overhead 足以改变结论时，才进行定向校准；不得为了指标完整而无条件增加热路径原子操作、锁或微观计时。

### 标准三：能比较方案

性能比较必须保证对照条件足够一致，否则数字只能作为探索性观察，不能作为优化收益结论。

- baseline 与 candidate 使用相同硬件/runner 类型、构建配置、数据规模、数据初始状态、负载分布、线程数、同步策略、压缩策略和测量边界。
- 明确记录 workload、参数、随机种子（如适用）、预热方式、运行时长、重复次数和环境信息；不能复现的环境差异必须披露。
- 正式比较应有足够重复，报告中位数及波动范围；对差异小于测量波动的结果，不宣称稳定收益。
- 一次比较尽量只改变一个主要设计变量或参数组。若同时改变多个变量，必须明确说明无法单独归因。
- Smoke、Quick Tune 和短时 Soak 用于验证流程、覆盖和输出契约，不等同于正式性能 A/B；不得用单次或短时 Smoke 的数值宣布性能提升。

### 标准四：能支持调参

测量体系应能帮助开发者提出并验证调参假设，而不是只输出大量指标。

- 能从前台吞吐/延迟、WAL 等待、容量等待、Flush/Compaction 完成速率和积压趋势，判断当前参数是否使前台与后台能力失衡。
- 能观察参数变化后吞吐、延迟、写放大、后台积压、资源消耗和恢复行为的共同变化，避免只优化单一指标而恶化整体行为。
- 调参实验必须记录 baseline 参数、candidate 参数、变化项、负载条件和结果；优先采用小范围、可解释、可回退的实验。
- 参数收益必须在代表性负载和足够运行时间下复核。短时 Smoke 只验证功能与测量路径，不作为修改生产默认值的依据。
- 当证据不足以区分候选参数时，保留当前默认值并标记待验证，不通过推测或单次噪声强行选出“最优值”。

### 最小可用报告要求

一个可用于设计评审或调参决策的报告，至少应包含：

1. **实验身份**：提交 SHA、构建类型、平台/runner、数据库初始状态、负载配置、关键参数和测量窗口。
2. **前台结果**：请求/成功请求/已应用写入条目吞吐，以及有代表性的延迟统计；各自分母必须明确。
3. **路径与后台结果**：足以解释瓶颈的主要等待/阶段数据，以及 Flush/Compaction 完成量、积压或队列变化。
4. **代价与有效性**：写放大或相关字节口径、采样间隔/样本数、快照一致性、估算可用性和已知测量开销。
5. **比较结论**：重复次数、中心值、波动范围、相对 baseline 的变化，以及结论属于 Smoke、探索性测量还是正式性能比较。
6. **决策状态**：已证实的瓶颈、支持或否定的调参假设、尚未验证的风险，以及是否有足够证据改变设计或默认参数。

如果某项指标对当前实验不适用，或当前实现无法可靠测量，应明确标记 unavailable/not applicable 并说明原因；不得为了填满报告而补造零值或增加没有决策价值的计时点。

### 明确不作为完成条件的事项

- 不要求所有内部阶段、所有结构字段或全部 93 个 DurationSnapshot 字段都在每种报告中逐项展示。
- 不要求为每个函数、每把锁或每次内存分配增加计时器。
- 不要求每次代码修正都运行完整性能矩阵；编译、格式、文档和局部契约修正优先执行对应的定向测试。
- 不要求 Smoke 具备正式性能实验的统计强度；Smoke 只需证明路径真实执行、数据正确、报告契约有效。
- 不因短时结果或单一指标的变化直接调整生产默认策略。

### 后续工作优先级与完成判定

后续优先处理会影响上述四项标准的真实缺口，顺序为：

1. 修正会导致分母、单位、采样有效性、时间边界或输出命名误导的确定性错误。
2. 补齐能够区分前台瓶颈与后台积压的必要指标和可验证门禁。
3. 让代表性写入/后台负载可以重复运行，并能输出可比较的实验身份、结果和波动。
4. 对可能影响结论的采集开销做定向校准。
5. 在有足够证据时，开展针对性参数实验；长时间 Soak 和 Windows 合并前验证按发布/集成阶段安排。

当开发者能够使用现有报告定位主要瓶颈、解释测量代价、在可比条件下判断方案差异，并用结果验证参数假设时，测量体系即达到本计划所要求的“可用”状态。剩余的低价值字段覆盖和微观观测可以留待确有决策需求时再做，不阻塞库设计优化与调参工作。



## 59. 2026-12-23 四标准整体复核与本轮修正

本轮按第 58 节四项可用性标准审查，不以字段数量作为完成目标。

- **定位瓶颈**：Soak 的运行中窗口继续标记 weak snapshot；结束时在写线程 join、Flush/Compact 收尾后核对 Flush/Compaction 的 queued、inflight、submitted/started/completed 与 immutable 状态。只有后台维护闭合时才输出最终静止窗口延迟分布，否则明确 unavailable 并令 Soak 失败，避免把队列尚未静止的数据伪装成完整累计分布。
- **判断代价**：放大基准将自动 MemTable/WAL 轮转阈值置于本轮写入总量之上，按输入规模设置 SST 上限以保证每批单 SST，拆成四个显式前台 Flush 批次；逐批验证实际 Flush 计数增量，五行统一要求四张实际 Flush 输出。输出明确标记 `flush_trigger=foreground_explicit_batches`，不得解释成自然后台 Flush。FPR 分母增加溢出检查，并验证假阳性与正确拒绝之和不超过读窗口内 Filter lookup 数；报告 Filter lookup 总数、FPR probes、实际 Compaction 输出字节及读窗口 L0 文件数，确认 L0 在读窗口保持静止。
- **比较方案**：五行使用相同的四批写入/Flush 边界，Put 计时排除显式 Flush 时间；读窗口仍以维护静止快照为起点，并验证读窗口内层文件、Flush/Compaction 计数和后台任务状态不变。
- **支持调参**：Soak 最终报告补充 quiescent 直方图窗口及 immutable 入队到读视图发布累计值；运行中队列深度、backlog、inflight 和 oldest age 仍用于识别持续积压。Smoke 仅验证工作负载和测量契约，不用于生产默认值决策。



- **Compaction 延迟口径复核**：最终延迟项命名为 `compaction_call`，明确其计时对象是 `CompactLocked` 调用（可能包含 no-op/drain 调用），不能将样本数等同于成功 Compaction 数。成功完成量仍以 `compaction_completed_delta`、`compaction_output_bytes_delta` 和 Soak 覆盖门禁报告；调度器 submitted/started/completed 用于判断任务生命周期是否闭合。CI #1585 实测中调用延迟样本为 529，实际完成 Compaction 为 443，二者是不同事件口径，不应强求相等。

本节记录的是代码实现目标和验收口径；是否完成必须以本次提交 SHA 的 Linux 构建、CTest、TSan、测量 Smoke 与实际归档输出为证。Windows 按既定流程暂缓，合并前再补整体验证。


## 60. 2026-12-23 CI #1590 验证与四标准可用性复核

### 验证身份

- 分支：`correctness/integrity-gate-20261213b`
- 提交：`f2578a7a8efd8408ff4bfec1120d336a0dc1985d`
- CI：#1590 / run `51186467892`
- 平台：Linux Ubuntu 26.04.1、GCC 15.2.0、Release；另有 Linux TSan Debug。
- Windows MSVC 按开发阶段策略跳过。

### CI 验证结果

- Linux GCC 全目标构建成功；CTest 29/29 通过，总耗时 17.01 秒。
- Linux TSan 构建及 MPSC、并发写读、快照和 DB 数据完整性 smoke 通过。
- Tune Quick Smoke、Soak write-path profile smoke、Measurement Smoke 均通过。
- Soak 负载为 2 秒，写入 43,520 entries、读取 1,144,576 次，运行期 errors=0。
- Soak 最终快照为 quiescent：Flush backlog/inflight=0/0，Compaction backlog/inflight=0/0，immutable=0；Flush 调度 submitted/started/completed=684/684/684，Compaction 调度=452/452/452。
- Soak 本轮负载期间完成 Flush 677 次；实际 Compaction 完成 312 次，输出 279,287,767 bytes；merge eligible=312、output-build eligible=34,325。live/reopen 校验错误均为 0，最终 RESULT=PASS。
- 最终延迟直方图输出 `metric=compaction_call`，samples=453；实际 Compaction 完成量为 312。两个数字分别代表调用样本和成功完成事件，不作相等性约束。

### 放大基准 smoke 的口径核对

五种配置均满足相同的测量契约：

- `flush_trigger=foreground_explicit_batches`、`flush_batches=4`、`measured_flushes=4`。
- 每行均有 1 次实际 Compaction；输出字节为 96,604 至 97,112 bytes。
- 读窗口 `L0_files=0` 且 `L0_static_during_read=1`。
- 每行 `filter_lookups=4000`、`FPR_probes=400`；`filter_fp + filter_rejects=400`，FPR 分母边界通过。
- 写和读各有 125 个延迟样本，采样间隔均为 32；Put 计时窗口明确包含 key/value 构造，但不包含显式 Flush 时间。

该基准是单次短 smoke：可验证五行测量对象、Flush/Compaction 覆盖、FPR 分母和读窗口静止性；不能据此比较配置优劣或调整生产默认值。

### 四项标准复核

1. **能定位瓶颈**：前台吞吐/延迟、Flush/Compaction 调度生命周期、backlog/inflight、immutable、完成量和输出字节已有可用观测；本轮 Soak 证明后台工作最终闭合。更细的 WAL/锁/后台阶段归因仍按具体调优问题补充，不作为无条件扩展字段的理由。
2. **能判断代价**：写入分母、采样间隔/样本数、显式 Flush 时间、写放大/空间放大、Filter lookup/FPR 分母和 Compaction 输出均有明确口径；`compaction_call` 与完成量已分离。
3. **能比较方案**：放大基准五行已统一输入、Flush 批次和读窗口，但当前 CI 仅为单次 smoke；正式性能比较仍需同 runner、同负载、至少五轮 A/B 并报告中位数及波动范围。
4. **能支持调参**：当前报告可用于发现前台/后台失衡并验证测量路径；尚未完成足够重复的测量开销校准及正式参数 A/B，因此不据此更改生产默认值。

### 未执行与后续边界

- 本轮 instrumentation overhead 20,000 operations × 5 repeats、实际 DB 性能矩阵、CAS/Flush builder A/B 和持续 Flush Soak 均未执行（CI 对应步骤 skipped）。
- Windows MSVC 整体验证仍待合并主分支前执行。
- 本轮通过证明测量链路可运行、口径可信和 Soak 收尾闭合；不等于正式性能基线建立，也不表示所有微观阶段均已覆盖。
- 下一步优先做一次定向、至少五轮的测量开销 A/B（先固定负载与 runner），再依据结果判断默认采样配置是否有可接受扰动；随后选择一个明确瓶颈开展单变量参数实验。避免同时启动无关的全量性能矩阵。


## 61. 2026-12-23 Soak Flush 发布数与调度工单数拆分

CI #1590 的最终 Soak 日志同时报告了 `flush_completed_delta=685` 与最终调度器生命周期 `684/684/684`。复核 `DB::FlushOldestImmutable`、`FlushImmutablesParallel`、`DB::Flush` 和 Stats 赋值路径后，确认两组数统计不同对象：

- `Stats::flushes` 在每个 immutable 成功提交并发布后递增，表示成功发布的 immutable/SST 数；前台 `DB::Flush()` 和后台 Flush 工单都可能触发发布，一个后台工单也可能发布多个 immutable。
- `Stats::scheduler_flush_tasks` 来自调度器 `FlushCompleted()`，表示已完成的后台 Flush 工单数。
- 因此 685 与 684 的差异不能仅凭差值归因于某一次前台收尾 Flush，也不能要求二者相等。

本轮将最终 Soak 字段拆为：

- `flush_published_delta`：成功发布的 immutable/SST 数。
- `flush_scheduler_completed_delta`：后台调度器完成工单数。

两个字段分别执行单调性检查；若快照计数回退，输出 `unavailable`，不再静默输出 0。Compaction 的 `compaction_completed_delta` 仍表示实际完成 Compaction 数，调度器生命周期仍由最终 quiescence 行单独报告。

验收：必须核对新字段同时出现、数值与 Stats 差分一致，且 Soak 最终 backlog/inflight=0；不得将发布数量和调度工单数量合并成单一“Flush 完成数”。


## 62. 将测量开销校准从完整性能矩阵中独立触发

当前 CI 的重复测量开销校准为 `20,000 operations × 5 repeats`，本身不依赖 CAS、Flush builder 或多线程端到端 A/B。此前它与整套扩展性能矩阵共用 `run_performance` 开关，导致只想验证插桩开销也必须启动全部昂贵实验。

本轮为 `workflow_dispatch` 增加独立布尔输入 `run_metrics_overhead`：

- 设为 true、`run_performance` 保持 false：仅运行测量开销重复 A/B，以及 correctness 分支上的同 runner pre-cache/TLS-cache 对照。
- `run_performance=true`：保留原有完整扩展性能矩阵行为，包含测量开销步骤。
- 普通 push/PR 不启用该输入，不增加常规 CI 成本。

定向校准入口：GitHub Actions → ci → Run workflow，选择当前 correctness 分支，仅勾选 `run_metrics_overhead`。必须保存每个线程数/模式的 5 次原始值、median、MAD、CV 和配对开销范围；若 runner 噪声过大，先报告不可判定，不据单轮结果调默认采样率。


## 63. 2026-12-22 测量开销校准 CI #1591 结果与同 runner 对照修复

- 手动触发 Run #1591（event=workflow_dispatch），HEAD 为 `fdee6aa4af9caaa24faac0a2af79e0e49abede7d`。Linux GCC 全量构建、CTest、Tune/Soak smoke 和 Linux TSan 均通过；Windows 按开发分支策略跳过。
- 独立 Put-only 校准命令 `lsm_bench_metrics_overhead 20000 5` 成功，1/4 writer threads 各 5 repeats；value=256 bytes、sync_wal=0、maintenance outside timer、sampling_scope=per_slot。每种模式计时只覆盖 Put。
- 1 thread 中位数 ns/op：disabled 892.3（CV 14.88%）、hot_path_counters_only 1110.3（CV 1.18%）、low_1_64 1163.3（CV 1.99%）、full_1_1 3111.9（CV 0.99%）。相对 disabled 的汇总开销分别为 +24.43%、+30.37%、+248.75%；配对开销 median/MAD：counters +24.43%/11.55、1/64 +28.89%/16.44、1/1 +246.62%/35.27（范围分别 -4.52..35.98%、-1.21..45.32%、160.96..281.89%）。
- 4 threads 中位数 ns/op：disabled 1092.1（CV 1.69%）、hot_path_counters_only 1332.7（CV 22.33%）、low_1_64 1355.3（CV 1.62%）、full_1_1 2182.5（CV 1.80%）。相对 disabled 汇总开销 +22.04%、+24.10%、+99.85%；配对开销 median/MAD：counters +22.74%/2.22、1/64 +24.10%/0.92、1/1 +100.32%/2.95（范围分别 16.97..104.47%、23.19..29.47%、94.16..112.37%）。
- 解释限制：4-thread counters-only 有单轮 2154.3 ns/op 离群值，CV 22.33%、配对最大值 104.47%，因此该项暂不能视为稳定的精确开销估计；应保留原始轮次并复测。1-thread disabled 基线 CV 14.88%，配对结果也应优先于非配对汇总值解读。1/64 与 1/1 的 4-thread CV 较低，但这只是该 runner/负载的测量开销，不可直接外推生产环境。
- 同 runner pre-cache/TLS-cache 对照失败于基准 harness 编译：历史 worktree 缺少当前 harness 引入的 `benchmarks/bench_temp_dir.h`。旧脚本只复制 `bench_metrics_overhead.cpp`，未复制该头文件；不是库实现编译失败，也未产生任何 A/B 性能样本。
- 修复：对 baseline 与 TLS-cache 两个 worktree 同步复制并比较 `bench_metrics_overhead.cpp` 和 `bench_temp_dir.h`，再分别构建。修复提交后的 CI 必须重新运行；在成功完成五轮交错 A/B 前，该比较仍标记为未验证。


## 64. 2026-12-23 CI #1593 测量开销及 TLS-cache 同 runner A/B 验证

- Run #1593：`51207097372`，event=`workflow_dispatch`，HEAD=`3feecd9784627663eefbd7ad53228cc9807d23bc`。Linux GCC、Linux TSan、主测量开销校准、同 runner A/B、测量 Smoke 均成功；Windows 按分支约定跳过。数据完整性专项 `PASS=770 BUG=0 FAIL=0`。Sustained Flush parallel-builder Soak 本轮 skipped，不计为通过。
- 同 runner 对照版本：baseline=`84546f9c246b92ab6af0cab05bb793314c18f9b3`，TLS-cache=`57661d7dd048d15c34ec9d896efe73fc4b8634e6`，当前 harness HEAD=`3feecd9`。两版本 library diff 仅为 `include/lsm/metrics.h`；两版本使用完全相同的 `bench_metrics_overhead.cpp` 和 `bench_temp_dir.h`（SHA256 harness=`d4012f76fcf63a688cbfa05f7ee9acc11216ae19dea24aadf333b94944639a84`）。两个独立 worktree 均成功构建。
- A/B 执行 5 个交错 round（baseline/TLS-cache 次序交替）；每个版本每个 round 执行 20,000 Put × 5 repeats，1/4 writer threads，disabled/counters-only/1:64/1:1 四模式。下表为五个 round 内各自五次 repeats 的 ns/op 中位数，再对五个 round 中位数取中位数；不是把所有原始样本混成一个总体分布。

| Threads | Mode | baseline median ns/op | TLS-cache median ns/op | TLS-cache vs baseline |
|---:|---|---:|---:|---:|
| 1 | disabled | 611.3 | 619.1 | +1.28% |
| 1 | counters-only | 845.5 | 865.4 | +2.35% |
| 1 | 1:64 | 880.3 | 876.4 | -0.44% |
| 1 | 1:1 | 2346.4 | 2361.0 | +0.62% |
| 4 | disabled | 748.0 | 727.3 | -2.77% |
| 4 | counters-only | 864.2 | 844.3 | -2.30% |
| 4 | 1:64 | 882.0 | 863.8 | -2.06% |
| 4 | 1:1 | 1423.9 | 1414.8 | -0.64% |

- 解释：本次 TLS-cache 与 baseline 的差异落在约 -2.77% 至 +2.35% 范围，方向随线程数/模式变化，没有显示出稳定且显著的 Put-only 吞吐回归或收益。该结论仅限当前 runner、当前 Put-only 负载和该两个 revision；不能替代真实混合读写/Flush/Compaction 负载，也不能据此调整生产默认值。
- 主校准与同 runner A/B 需区分：主校准单次执行的五轮配对开销反映 instrumentation 相对 disabled 的成本；同 runner A/B 则对比两个库 revision，二者回答不同问题。
- **独立测量开销主校准（CI #1591）**：1 thread 的 disabled/counters-only/1:64/1:1 中位数分别为 892.3/1110.3/1163.3/3111.9 ns/op；4 threads 分别为 1092.1/1332.7/1355.3/2182.5 ns/op。相对 disabled 的汇总开销分别为 1 thread +24.43%/+30.37%/+248.75%，4 threads +22.04%/+24.10%/+99.85%；其中 4-thread counters-only 的 CV=22.33%，存在明显离群轮次，不能视为稳定精确估计。详细配对 median/MAD/范围见第 63 节。
- **同 runner A/B 的 baseline 侧数据（CI #1593）**：1 thread 的 disabled/counters-only/1:64/1:1 中位数分别为 611.3/845.5/880.3/2346.4 ns/op；4 threads 分别为 748.0/864.2/882.0/1423.9 ns/op。这些数值是 baseline revision 在五个交错 A/B round 中的 round 中位数再取中位数，属于版本对照数据，不是独立测量开销主校准。按该组数据相对 disabled 计算，1:64 约为 +44.0%（1 thread）/+17.9%（4 threads），counters-only 约为 +38.3%/+15.5%，1:1 约为 +284.0%/+90.1%；这些比例仅作该 A/B harness 下的参考，不能替代 #1591 主校准结果。1:1 采样代价很高；counters-only 也并非零成本。应在报告中始终显式标注实验批次与测量模式，性能结论优先使用 disabled 或经校准的低开销配置。
- 已验证：历史 worktree 缺失 `bench_temp_dir.h` 的问题修复有效；A/B 两边使用相同 harness，五轮均执行；Linux GCC/TSan 成功。
- 未验证/待处理：本轮 sustained Flush builder Soak 未执行；尚未完成真实库完整性能矩阵、持续 Flush Soak、CAS/Flush builder 的正式五轮性能比较；Windows 整体验证仍按计划留到合并主分支前。不得把本次 Put-only A/B 解释为整个 TLS-cache 优化的最终性能结论。


## 20. 2026-12-23 全量结果参数审查

本轮统一审查输出字段时采用以下判定：每个字段必须有定义、单位、统计窗口、分母/样本数、采集状态和有效性边界。不能确认的字段标为 unavailable，不得以 0 代替缺失或未触发。

| 输出工具/字段组 | 参数含义与可测性结论 | 使用边界 |
|---|---|---|
| `lsm_tune` workload | mode、threads、preload_keys、ops_per_thread、sync_wal、rounds、latency_sample_interval、value_bytes | 记录了负载规模，但仅适用于该合成 workload；sync=0/1 分开解释 |
| `lsm_tune` write/mixed | write_ops/s、mixed_ops/s、P95/P99、slowdowns、stops | write 与 mixed 是不同阶段；mixed 的 ops 是读写操作总数；延迟为每 64 次采样的近似样本统计 |
| `lsm_tune` pending bytes | 收尾时 pending_compaction_bytes 瞬时快照 | 不代表运行期峰值；schema v3 使用 `median_pending_bytes_snapshot` |
| `lsm_soak` workload/config | seconds、keys、threads、read_pct、vmin/vmax、sync、sample_secs、profile、measure_write_path、sample_every、flush/compaction threads、MemTable 阈值、L0 trigger、门禁阈值 | 必须同时归档环境变量覆盖后的 `soak_config`，仅命令行头不足以复现实验 |
| `lsm_soak` sample | write_entries、gets、flushes、compactions、immutable、queue/backlog、RSS、handles、pending bytes | 采样点瞬时值；峰值必须明确由样本最大值计算；采样间隔与实际窗口秒数同时保留 |
| `lsm_soak` queue | queued、backlog(queued+running)、inflight、submitted/started/completed delta、rate、mean wait、oldest queue/inflight age、aggregate task run time | task-run 是并行 worker 累计时间，不能当墙钟时间；oldest age 是瞬时年龄；任务计数须分清 scheduler 工单与成功发布的 SST |
| `lsm_soak` latency/profile | sampled calls、eligible、sample_every、sampling scope、mixed intervals、overflow、estimated/sampled duration、P50/P95/P99 | 采样外推仅在分母、单调性、无溢出及采样策略一致时有效；父子/并行阶段不可相加 |
| `lsm_soak` final | quiescence、pending bytes、四种 oldest age、backlog/inflight、submitted/started/completed、flush publish、compaction completed/output bytes | 只有 quiescent 状态才可解释最终直方图；最终显式 Flush/Compact 不得计入负载期覆盖门禁 |
| `lsm_write_path_profile` | key/node/metric/value/method/details、valid、baseline delta | value=0 且 valid=false 表示不可用，不能解释成真实零；百分位为桶上界区间近似 |
| `lsm_bench_write_contention` | sync_wal、collect_stats、threads、repeat、operations、elapsed、throughput、write outcomes、WAL batches/records、avg batch、stage estimates、sampled/eligible、P50/P95/P99 | Put-only 计时不代表 Flush/Compaction 稳态；阶段 ns/op 是并发累计工作量外推，不是可相加的墙钟分解 |
| `lsm_bench_metrics_overhead` | disabled/counters-only/1:64/1:1、threads、repeat/order、elapsed、ns/op、effective throughput、eligible/sampled、stage coverage、median/MAD/CV/paired overhead | 只测 Put-only 观测扰动；低频阶段覆盖次数独立报告；不可把 1/64 解释为总开销也缩小到 1/64 |
| `bench_amplification` | keys/reads、Put/Get throughput、P99、sample count、Flush batches、maintenance drain、Flush/Compaction output、L0、RA、SST_WA、SA、FPR probes/cache counters | 四次前台显式 Flush 与后台 Compaction 分开；FPR 仅统计 missing-key filter decisions；Smoke 不作为正式策略结论 |
| `bench_flush_breakdown` | 组件阶段耗时 | 裸文件/独立组件代理微基准，不是 DB::Flush 真实阶段分解 |
| `bench_mt` | 并发工作量、阶段累计时间、clean_open_ms、verify_ms | clean restart 不等于 crash WAL replay；并行累计时间不可相加为总耗时 |

### 已修正的结果参数问题

- `lsm_tune` 延迟采样此前先转整数微秒，亚微秒样本会截断为 0；现改为纳秒保留，并按最近秩计算 P95/P99。
- `lsm_tune` quick/full 原为 2/3 轮，现改为 5/7 轮，满足至少五轮的比较下限。
- `pending_bytes` 原字段实际为收尾瞬时快照，现改为 `pending_bytes_snapshot`，JSON schema 升为 v3，并明确不是峰值。
- 本表是输出参数解释和使用边界，不代表所有路径均已完成正式性能覆盖；缺少独立环境元数据或真实负载覆盖的项目仍须由 CI 归档与专项基准补齐。

## 21. 2026-12-23 真实写入路径矩阵、CAS/Spin/Flush A/B 与持续 Soak 结果

### 验证身份与 CI

- 分支：`correctness/integrity-gate-20261213b`
- HEAD：`df08efd586737d698a81f1a671ac8faa271bdab7`
- CI：[ #1625 ](https://github.com/jefferyliangmh/lsm-tree/actions/runs/51235219335)，Linux GCC Release 与 Linux TSan Debug 均成功；Windows MSVC 按阶段策略跳过。
- GCC 的全目标构建、回归、`lsm_tune quick smoke`、Soak profile smoke、写入路径归因、真实 DB 写入矩阵、WAL CAS batch-window、CAS fixed/adaptive 端到端、adaptive 决策诊断、completion spin Put-only 与端到端、Flush builder 五轮 A/B、结构对照、持续 Flush Soak、measurement benchmark smoke、结果归档均成功。
- 独立 Metrics overhead calibration 与同 runner TLS-cache A/B 在本次专用入口中按设计跳过；measurement benchmark smoke 中出现的短校准数据不得冒充正式主校准。
- 结果归档：Actions artifact `write-path-diagnostic-df08efd586737d698a81f1a671ac8faa271bdab7`，76 个文件，压缩后 222,827 bytes，保留 30 天。包含环境信息、基线 TSV、各轮 A/B 原始日志和四组 Soak 日志。

### 真实 DB 写入矩阵的初步观察

以下为 `lsm_bench_write_contention` 的六次重复中位数，单位 op/s；`collect_stats=0` 为主要吞吐口径，`collect_stats=1` 只用于归因：

| Sync WAL | Writer 数 | 关闭统计 | 开启统计 |
|---|---:|---:|---:|
| 0 | 1 | 1,700,480 | 1,033,805 |
| 0 | 2 | 804,533 | 626,279 |
| 0 | 4 | 859,549 | 664,721 |
| 0 | 8 | 275,659 | 227,976 |
| 1 | 1 | 763,162 | 498,691 |
| 1 | 2 | 410,493 | 337,655 |
| 1 | 4 | 422,235 | 343,615 |
| 1 | 8 | 212,700 | 195,672 |

- 统计开启时吞吐明显低于关闭统计；因此任何阶段归因结果都必须和无统计吞吐分开呈现，不能把插桩运行速率当作生产吞吐。
- 2 writer 的 Sync=1 以及部分 4 writer 轮次 CV 偏高，需在独立、同 runner、交错实验中复核，不据此下精细扩展性结论。
- Sync=0/1 是不同持久化语义，必须分开比较；此矩阵是 CI runner 合成 workload，不代表生产盘的持久化吞吐。

### CAS 与 Flush builder 端到端 A/B

`bench_mt` 五轮数据的 Put、8-thread Read、Mixed 中位数（op/s）：

| 配置 | Put | Read | Mixed |
|---|---:|---:|---:|
| WAL CAS batch=0 | 1,333,727 | 2,029,336 | 282,241 |
| WAL CAS fixed 5µs | 532,210 | 2,002,317 | 272,777 |
| WAL CAS adaptive 5µs | 1,332,041 | 2,036,747 | 290,279 |
| Flush builders=1 | 1,323,321 | 1,932,871 | 289,887 |
| Flush builders=2 | 1,336,579 | 1,972,179 | 290,653 |
| Flush builders=4 | 1,325,609 | 1,993,433 | 296,511 |

- 在该端到端样本中，fixed 5µs 的 Put 中位数明显低于 batch=0 和 adaptive 5µs；adaptive 5µs 与 batch=0 的 Put 中位数接近。当前不能接受 fixed 5µs 为默认候选；须检查 fixed wait 的实际触发路径、调度等待和 WAL batch 形成情况，并做独立复核。
- Flush builders=1/2/4 的 Put 中位数差异不足约 1.1%，Read/Mixed 有小幅波动；本次数据没有证明增加 builder 能带来稳定的前台吞吐收益。是否增加默认 builder 数应继续看持续 Soak 的后台积压、CPU/RSS 和尾延迟，而非只看 Put。
- 五轮结果的端到端有效性检查和数据完整性均通过；本表为当前 runner 观察，不作为跨机器绝对性能结论。

### Completion spin 与结构参数的边界

- Put-only spin-budget 的 8 writer 结果对 spin 数高度敏感，但不同配置日志中仍有显著环境/运行波动；不能单凭该组 Put-only 结果调整默认值。
- 五轮 `bench_mt` 端到端对照中，spin=250/1000/4000 的 Put 中位数分别约 1.347M/1.353M/1.367M op/s；Mixed 中位数分别约 371k/354k/294k op/s。当前样本提示低 spin 可能改善 Mixed，但 Put 差异很小；需要结合 P95/P99、CPU 消耗和重复环境复核。
- MemTable shards=4/8 的 Put-only 对照已执行，但当前 CI 输出尚不足以证明其端到端收益；不据此更改默认 shard 数。
- WAL CAS batch=0 与其他配置的 Put-only 结果显示配置敏感性很强；端到端数据优先于单一 Put-only 数值。

### 持续 Flush builder Soak

四组 10 秒负载 Soak 全部 PASS：

| Writers | Flush builders | 负载期完成 Flush | Compaction 完成 | 输出字节 | 正确性/资源门禁 |
|---:|---:|---:|---:|---:|---|
| 4 | 1 | 496 | 35 | 777,183,781 | PASS |
| 8 | 1 | 625 | 64 | 678,598,455 | PASS |
| 4 | 4 | 486 | 17 | 751,227,167 | PASS |
| 8 | 4 | 650 | 73 | 756,829,180 | PASS |

- 四组均满足至少 4 次负载期 Flush；`errors=0`、`live_bad=0`、`reopen_bad=0`，RSS 与 handle 门禁均 OK。
- Soak 的窗口快照标记为 weakly consistent；队列 backlog/inflight 是窗口观测，不应将瞬时 backlog=1 解读为持续积压。Flush completed 与 Compaction completed 是已完成任务计数，不能用 scheduler submitted 数替代。
- 4 builders 在 8 writers 组的 Flush/Compaction 完成数较高，但 4 writers 组并未显示相同趋势；10 秒短 Soak 不足以据此认定 4 builders 普遍更优。需要更长时间、相同输入规模和配对运行后再判断稳态收益。

### 本阶段结论与后续工作

1. **已验证**：真实 DB 矩阵和指定 A/B/Soak 入口可运行；Linux GCC 回归与 TSan 均通过；四组 Soak 正确性与资源门禁通过。
2. **初步性能信号**：fixed 5µs CAS 在端到端 Put 上出现显著回归；adaptive 5µs 未出现同等回归；Flush builder 数对短时 Put 的影响很小；低 completion spin 对 Mixed 有值得复核的信号。
3. **未验证**：正式独立 Metrics overhead calibration、TLS-cache 版本 A/B、长时间持续 Soak、生产磁盘 Sync=1 持久化性能、跨机器复现、Windows 整体验证。
4. **下一步优先级**：
   - 首先审查 fixed 5µs WAL CAS 的实际等待/批次形成路径，解释端到端 Put 中位数约 60% 的下降；在解释清楚前禁止将其设为默认。
   - 以固定 CPU/runner、交错次序复核 spin=250/1000/4000 的 Mixed P95/P99、CPU 时间与吞吐。
   - 对 Flush builders=1/2/4 做更长的相同输入规模 Soak，比较 flush publish rate、compaction backlog、pending bytes、CPU/RSS 和尾延迟。
   - 将本轮基线、原始日志与环境信息作为当前 runner 的参考点；不得将其外推为生产环境承诺。

## 22. 2026-12-23 fixed CAS 5µs 回归的代码路径核查

### 代码事实

- `src/wal.cpp` 的 CAS leader 在获得 leader 权后决定是否执行 batch wait。只要 `wal_cas_batch_us > 0`，fixed 模式就无条件执行等待窗口；adaptive 模式才会进一步调用 `wal_internal::ShouldWaitForCasBatch`。
- `include/lsm/wal.h` 中的判定规则为：非 adaptive 一律等待；adaptive 遇到显式 sync 请求不额外等待；其他请求仅在 `active_writers > hardware_threads` 时等待。
- 当前 CI runner 为 4 个逻辑 CPU。因而 adaptive 5µs 在活跃 writer 数不超过 4 时跳过窗口，超过 4 时才可能执行；fixed 5µs 则不区分负载，leader 每次都支付窗口逻辑。
- 这与端到端数据方向一致：fixed 5µs 的五轮 Put 中位数为 532,210 op/s，batch=0 为 1,333,727 op/s；adaptive 5µs 为 1,332,041 op/s。该证据支持“无条件等待有害、自适应门控避免大部分低并发等待”的解释，但还不能单独证明唯一根因。

### 原始诊断数据

- adaptive diagnostic 日志记录：`adaptive_skips=301,958`；采样的 batch-wait calls=1,835、eligible=118,200、observed ratio=1.55%，采样 wait 时间合计 5.479ms。
- diagnostic 中记录的 leader_contention=379,842、completion CPU-relax iterations=257,098,157、completion yields=332,690。以上为该诊断窗口累计计数，不可与五轮未插桩吞吐混为同一统计口径。
- fixed 5µs 当前缺少与 adaptive 完全同构的端到端诊断日志，因此 fixed wait 的实际调用数、累计等待时间、批大小分布仍未形成直接证据链。

### 审查结论与行动

1. fixed 5µs 不应作为候选默认值；保持默认 `wal_cas_batch_us=0`、`wal_cas_batch_adaptive=false`，不改生产配置。
2. 下一轮应补齐 fixed/adaptive/0 三种模式完全同构的诊断输出：leader wait calls、eligible、实际等待时间分布、每批 records、每批 bytes、leader handoff 次数、CAS leader contention、完成等待和总 Put wall time。
3. 同一 runner 以 1/2/4/8 writers 交错运行，每配置至少 5 轮；同时保留统计关闭的吞吐主口径和单独诊断运行。不得从统计开启的诊断吞吐推断生产收益。
4. 单测需覆盖 adaptive 判定边界：sync 请求不等待、active_writers 等于 hardware_threads 时不等待、严格大于时等待、hardware_threads=0 按 1 处理、fixed 模式不受这些条件影响。
5. 在诊断数据解释 fixed 5µs 回归之前，不调整 WAL leader、batch wait 或完成水位语义；先补证据，再决定是否删除/重定义 fixed 窗口配置。

## 23. 2026-12-23 fixed/adaptive CAS 三模式同构诊断补充

- 第 21 节五轮端到端 A/B 已确认 fixed 5µs 存在明显吞吐退化；第 22 节代码审查确认 fixed 模式无条件执行窗口，而 adaptive 模式会根据显式 sync、活跃 writer 数与硬件并发数跳过窗口。
- 为避免只拿 adaptive 的诊断计数解释 fixed 的吞吐回归，CI 已将原 adaptive-only 诊断改为同一 runner、同一负载、同一 diagnostics 模式下依次执行 batch=0、fixed 5µs、adaptive 5µs 三种诊断，并分别归档 `mt-cas0-diagnostic.log`、`mt-casfixed5-diagnostic.log`、`mt-casadaptive5-diagnostic.log`。
- 诊断字段需重点比较 leader batch-wait calls/eligible、wait sampled duration、adaptive skips、leader contention、completion CPU relax/yields、batch records/bytes（若现有输出未覆盖则明确记为缺口）。
- diagnostics=1 会改变运行成本；三组诊断只用于解释内部路径，不参与吞吐排名。吞吐结论仍取第 21 节 diagnostics=0 的五轮交错数据。
- 本次后续专用 CI 由提交标记 `[run-write-path-experiments]` 触发；其余已经通过的回归、Soak 和 A/B 不重复扩大运行范围。

## 24. 2026-12-23 CAS 三模式同构诊断与五轮交错复核

### CI 与产物

- CI #1629 / Run ID `51238016317`，HEAD `37e9bb19a18a1fba69c8821de2229e0f2d20d574`，结论 success。
- Linux GCC Release 全部步骤通过；Linux TSan Debug 通过；Windows MSVC 按当前阶段约定 skipped。
- 本轮完成真实 DB 写入矩阵、WAL CAS batch-window A/B、五轮端到端 CAS A/B、三模式诊断、spin A/B、Flush builder A/B、结构对照、持续 Flush Soak 与结果归档。
- Artifact：`write-path-diagnostic-37e9bb19a18a1fba69c8821de2229e0f2d20d574`（78 个文件，约 227 KB）；三份诊断日志与五轮端到端日志均存在。

### 五轮交错端到端 A/B（diagnostics=0）

同一 runner、8 threads、每线程 100,000 ops，三种模式按五种轮次顺序交错。吞吐中位数（op/s）：

| 模式 | 并发写入 | Mixed 读写 | 相对 batch=0 |
|---|---:|---:|---:|
| batch=0 | 473,946 | 455,882 | 基准 |
| fixed 5µs | 434,110 | 433,613 | 写入 -8.4%；Mixed -4.9% |
| adaptive 5µs | 524,861 | 478,378 | 写入 +10.7%；Mixed +4.9% |

五轮 Mixed 吞吐原始值：
- batch=0：445,823 / 455,882 / 432,509 / 467,965 / 460,739。
- fixed 5µs：433,613 / 433,647 / 433,992 / 422,322 / 428,714。
- adaptive 5µs：465,000 / 478,836 / 458,064 / 478,378 / 481,705。

尾延迟中位数（ns，端到端日志采样口径）：

| 模式 | Write P95 | Write P99 | Mixed P95 | Mixed P99 |
|---|---:|---:|---:|---:|
| batch=0 | 78,396 | 153,295 | 82,366 | 107,042 |
| fixed 5µs | 71,361 | 158,575 | 55,876 | 91,958 |
| adaptive 5µs | 68,997 | 148,029 | 82,043 | 107,091 |

- fixed 5µs 的吞吐中位数低于 batch=0，但其 Mixed P95/P99 采样值也更低；不能只看尾延迟就认定它更优，需同时看吞吐和等待成本。
- adaptive 5µs 在本轮并发写入与 Mixed 吞吐中位数均高于 batch=0，Write P95/P99 也较低；Mixed P95/P99 与 batch=0 接近。
- 五轮样本仍只来自单一 CI runner，不能证明跨机器普遍收益，也没有测量 CPU 时间/能耗；当前结果只能作为继续复核的性能信号。

### 三模式同构诊断（diagnostics=1，仅用于解释路径）

相同 8-thread、100,000 keys、100,000 ops/thread 诊断负载。diagnostics 开启会改变运行成本，以下数据不参与吞吐排名：

| 指标 | batch=0 | fixed 5µs | adaptive 5µs |
|---|---:|---:|---:|
| leader batch-wait sampled calls | 0 | 4,321 | 1,048 |
| eligible | 0 | 277,813 | 68,031 |
| observed ratio | 0% | 1.56% | 1.54% |
| sampled wait duration | 0 ms | 13.987 ms | 3.075 ms |
| avg sampled wait | 0 ns | 3,237 ns | 2,934 ns |
| adaptive skips | 0 | 0 | 395,038 |
| leader contention | 315,114 | 522,187 | 336,931 |
| completion CPU-relax iterations | 352,762,026 | 242,651,764 | 239,076,509 |
| completion yields | 467,394 | 117,464 | 200,864 |
| WAL batch count（写阶段） | 486,555 | 278,204 | 464,273 |
| WAL records（写阶段） | 800,000 | 800,000 | 800,000 |
| 平均 records/batch | 1.64 | 2.88 | 1.72 |

- fixed 5µs 的 wait calls 与 sampled wait duration 明显高于 adaptive；同时 fixed 的平均 WAL batch 从 1.64 增至 2.88，但 leader contention 也从 315,114 增至 522,187。也就是说，fixed 确实形成更大的批次，却没有转化为更高吞吐；额外 leader 等待/竞争成本是需要关注的路径。
- adaptive 有 395,038 次跳过，wait calls 和 sampled wait duration 均显著低于 fixed；其平均 batch 1.72 接近 batch=0 的 1.64。该行为与 admission 策略一致。
- calls/eligible/observed ratio 是诊断计数器在当前采样配置下的观测值，不应把 sampled calls 误读成所有 leader 的无采样总调用数；计数器标记 weakly consistent。
- 当前诊断没有提供 CPU time、每批 bytes、leader handoff 次数的可靠独立分布；这些仍是测量缺口。completion wait 与 leader batch wait 可能重叠，禁止简单相加作为总等待时间。
- 三组均完成 Post-MT verify（errors=0）与 clean-restart recovery（verified_keys=1,300,000）；无数据完整性错误。

### 结论与决策

1. **fixed 5µs 不应进入默认配置**：五轮端到端写入与 Mixed 吞吐中位数分别低 8.4% 和 4.9%；诊断证实它无条件等待，等待调用/时间和 leader contention 均高于 adaptive。
2. **adaptive 5µs 是候选而非默认变更依据**：本轮五轮写入与 Mixed 吞吐分别高 10.7% 和 4.9%，且诊断显示大部分 leader 跳过窗口；但仅单 runner、单负载，不足以改变默认。
3. **生产默认保持不变**：`wal_cas_batch_us=0`、`wal_cas_batch_adaptive=false`。不修改 WAL leader、完成水位和批处理语义。
4. 后续集中完成：
   - 固定 runner 与 CPU 配额，增加 1/2/4/8 writers 交错 A/B，至少 5 轮，保留 diagnostics=0 吞吐主口径。
   - 对 adaptive/fixed/0 采集进程 CPU time、上下文切换与更完整的 wait 分布；如需增加计数器，先审查插桩开销并与吞吐运行隔离。
   - 增加更长的持续负载，覆盖 Sync WAL 与非 Sync WAL 两种语义；分别比较吞吐、P95/P99、CPU、flush/compaction backlog 和恢复正确性。
   - 独立完成 Metrics overhead calibration 与 TLS-cache A/B；当前专用入口跳过这两项，不得宣称已完成。


## 25. 2026-12-23 WAL CAS writer-count scaling 专项验证

### 目的与边界

- 第 24 节已经在 8 writers 下观察到 adaptive 5µs 的正向信号，但还不能验证其门控策略在低并发与高并发之间的切换是否合理。
- CI runner 报告 4 个逻辑 CPU；策略边界是 active_writers > hardware_threads 才允许 adaptive 等待。因此本专项固定 runner，比较 1/2/4/8 writers，验证 1/2/4 writers 是否避免不必要等待、8 writers 是否能在竞争压力较高时形成有效批次。
- 比较模式：CAS batch=0、fixed 5µs、adaptive 5µs。每个 writer 数至少 5 轮，轮内交错三种模式，五轮改变模式顺序，降低固定执行顺序偏差。
- 主吞吐运行 diagnostics=0，并固定 sync_wal=0；不把统计插桩数据混入吞吐结论。当前专项只回答非 Sync WAL 下 writer-count 的门控行为，不外推到 Sync WAL。
- 每个配置使用 lsm_bench_mt <writers> 100000 100000 0 <db-root> 0；保留并发写、读、50% Mixed、完整性验证与 clean-restart recovery 输出。每次运行设 5 分钟超时，任一失败即使专项失败。
- 日志按 writer 数、模式、轮次独立归档：mt-cas-scale-t<writers>-<mode>-r<round>.log。共 4 × 3 × 5 = 60 次运行。

### 判读规则

1. 先核对每次运行的 errors、missing、wrong、recovery verified keys；任何正确性失败都使该配置无效。
2. 分别对 1/2/4/8 writers 计算三种模式的五轮吞吐中位数、P95/P99 中位数与离散程度；不可将不同 writer 数的吞吐直接混成一个总排名。
3. 预期策略行为仅作为待验证假设：adaptive 在不超过 4 个 active writers 时跳过等待，8 writers 时才可能等待。必须用单独 diagnostics 日志核对实际跳过/等待计数；diagnostics=1 结果不得参与吞吐比较。
4. fixed 5µs 若在 1/2/4 writers 下持续低于 batch=0，说明无条件等待对低并发不利；adaptive 若低并发接近 batch=0 且在 8 writers 下改善吞吐或尾延迟，才具备继续扩展验证的依据。
5. 不因单一 runner 的五轮结果修改生产默认值。默认仍为 wal_cas_batch_us=0、wal_cas_batch_adaptive=false，直到 Sync WAL、CPU 成本、长时 Soak 和跨 runner 复现均有证据。


## 26. 2026-12-23 CAS writer-count scaling 五轮结果

### CI、环境与完整性

- CI #1632 / Run ID 51247432128，HEAD 1cf75cb395e30fff2d6d628789a72e47a86861bc，结论 success；Linux GCC Release 与 Linux TSan Debug 均通过，Windows MSVC 按阶段约定 skipped。
- Artifact：write-path-diagnostic-1cf75cb395e30fff2d6d628789a72e47a86861bc，63 个文件，其中 60 份 writer-count 原始日志。
- 环境：Ubuntu 26.04.1、GCC 15.2.0、Intel Xeon Platinum 8370C、4 个 online logical CPUs、ext4 runner workspace。
- 60 组运行全部完成，覆盖 1/2/4/8 writers × CAS batch=0/fixed 5µs/adaptive 5µs × 5 轮交错；sync_wal=false、diagnostics=false。每组 100,000 keys、每线程 100,000 ops。
- 完整性核查：60/60 日志均包含 Put、并发写、Read、Mixed、Post-MT verify 和 clean-restart recovery。Put errors=0、Read wrong=0、Mixed errors=0、missing=0、wrong=0、Post-MT verify errors=0；recovery verified_keys 在 1/2/4/8 writers 下分别为 250,000/400,000/700,000/1,300,000。所有组均通过。
- benchmark 输出中的 Stats 标记为 weakly_consistent；本节不使用这些窗口统计推断队列或维护状态。吞吐和延迟取 diagnostics=false 的端到端日志，P95/P99 是每轮采样延迟分位数再取五轮中位数。

### 吞吐结果

五轮中位数（op/s），括号为相对同一 writer 数 CAS=0 的变化：

| Writers | CAS=0 | Fixed 5µs | Adaptive 5µs |
|---:|---:|---:|---:|
| 1 | 1,368,495 | 541,819 (-60.4%) | 1,385,553 (+1.2%) |
| 2 | 909,513 | 394,915 (-56.6%) | 923,142 (+1.5%) |
| 4 | 797,438 | 487,948 (-38.8%) | 795,613 (-0.2%) |
| 8 | 385,748 | 420,308 (+9.0%) | 447,783 (+16.1%) |

50% Mixed 读写吞吐五轮中位数（op/s）：

| Writers | CAS=0 | Fixed 5µs | Adaptive 5µs |
|---:|---:|---:|---:|
| 1 | 1,022,774 | 630,520 (-38.4%) | 1,016,048 (-0.7%) |
| 2 | 1,057,120 | 575,930 (-45.5%) | 1,036,469 (-2.0%) |
| 4 | 687,876 | 413,336 (-39.9%) | 696,664 (+1.3%) |
| 8 | 326,874 | 309,099 (-5.4%) | 325,675 (-0.4%) |

### 延迟与离散程度

以下为五轮 P95/P99 中位数（ns）；CV 为五轮吞吐的 population CV：

| Writers | Mode | Write P95/P99 | Mixed P95/P99 | Write CV | Mixed CV |
|---:|---|---:|---:|---:|---:|
| 1 | CAS=0 | 867 / 2,838 | 1,544 / 2,815 | 0.3% | 2.1% |
| 1 | Fixed 5µs | 1,949 / 4,094 | 1,944 / 4,106 | 0.3% | 1.8% |
| 1 | Adaptive 5µs | 805 / 2,805 | 1,569 / 2,882 | 1.0% | 2.2% |
| 2 | CAS=0 | 4,143 / 10,174 | 4,442 / 10,605 | 2.2% | 2.7% |
| 2 | Fixed 5µs | 7,239 / 16,279 | 6,056 / 13,548 | 0.4% | 1.5% |
| 2 | Adaptive 5µs | 4,124 / 10,919 | 3,522 / 11,537 | 2.6% | 1.0% |
| 4 | CAS=0 | 11,631 / 24,907 | 23,722 / 40,322 | 1.8% | 1.9% |
| 4 | Fixed 5µs | 15,263 / 21,963 | 31,091 / 44,197 | 0.9% | 1.0% |
| 4 | Adaptive 5µs | 12,190 / 35,138 | 24,353 / 40,590 | 8.1% | 1.7% |
| 8 | CAS=0 | 110,923 / 192,461 | 113,243 / 167,392 | 7.4% | 1.4% |
| 8 | Fixed 5µs | 55,691 / 185,265 | 91,186 / 137,348 | 1.2% | 1.2% |
| 8 | Adaptive 5µs | 84,563 / 201,897 | 111,826 / 166,989 | 5.8% | 0.1% |

### 结果解释

1. **Fixed 5µs 在低并发下明显不合适**：1/2/4 writers 的写吞吐分别下降 60.4%/56.6%/38.8%，Mixed 吞吐分别下降 38.4%/45.5%/39.9%。其 8-writer 写吞吐虽提高 9.0%，Mixed 却下降 5.4%；不能据此作为通用默认策略。
2. **Adaptive 5µs 在 1/2/4 writers 下基本维持 CAS=0**：写吞吐变化 +1.2%/+1.5%/-0.2%，Mixed 变化 -0.7%/-2.0%/+1.3%。这与低于或等于 4 个逻辑 CPU 时跳过额外等待的设计目标相符，但本轮未单独启用诊断计数器，因此不能仅凭吞吐证明每个请求的 admission 分支行为。
3. **8 writers 下 adaptive 有正向写吞吐信号**：写吞吐中位数 +16.1%，Write P95 从 110,923ns 降到 84,563ns；但 Write P99 从 192,461ns 增至 201,897ns。Mixed 吞吐基本持平（-0.4%），Mixed P95/P99 也基本持平。故收益主要体现于并发写阶段，不是全面的读写混合收益。
4. 8 writers 的 CAS=0 写吞吐 CV 为 7.4%，adaptive 为 5.8%；4 writers adaptive CV 为 8.1%，受第 5 轮 647,158 op/s 的低值影响。五轮数据足以作为候选筛选信号，但仍有 runner 噪声和尾部离散风险。
5. Fixed 5µs 在 8 writers 下 Write/Mixed P95/P99 均有较低观测值，但其 Mixed 吞吐下降且低并发性能严重退化。不能仅以部分尾延迟分位数改善推导默认启用。
6. 本专项仅覆盖 sync_wal=false、单一 4-vCPU runner、当前 synthetic workload；未测 CPU time、上下文切换、能耗、Sync WAL、长时 Soak 或跨 runner。Stats 为 weakly consistent，不能从中得出精确 backlog 或内部等待总量。

### 决策与后续

- 不改生产默认：wal_cas_batch_us=0、wal_cas_batch_adaptive=false。
- Fixed 5µs 不进入默认候选；Adaptive 5µs 保留为需要继续验证的可选候选，当前证据不足以全局启用。
- 下一阶段优先补充 adaptive/fixed/0 的独立诊断运行，确认 1/2/4 writers 的 skip/wait 行为与 8 writers 的等待触发情况；吞吐运行和 diagnostics 运行必须分开。
- 再以相同 writer-count 维度增加 Sync WAL 测试，分别比较吞吐、P95/P99、CPU 时间、上下文切换、恢复正确性；之后再做更长 Soak 和第二 runner 复现。
- Metrics overhead calibration 与 TLS-cache A/B 仍未完成；本次 #1632 专项入口明确跳过，不将 smoke 或普通 benchmark 输出冒充正式校准。


## 27. 2026-12-23 Sync-WAL CAS writer-count scaling 复核

### CI、环境与数据完整性

- CI #1634 / Run ID 51249876346，HEAD d2c9cc1ed50e08b942567604c4e7b1e8a18b3daf，结论 success；Linux GCC Release 与 Linux TSan Debug 均通过，Windows MSVC 按当前阶段约定 skipped。
- 新增的 Sync-WAL writer-count scaling 与 Sync-WAL wait-path diagnostic 两个步骤均执行成功；本轮其他扩展性能矩阵按设计 skipped。
- Artifact：write-path-diagnostic-d2c9cc1ed50e08b942567604c4e7b1e8a18b3daf，75 个文件；包含 60 份吞吐原始日志、12 份诊断原始日志及环境信息。
- 环境：Ubuntu 26.04.1、GCC 15.2.0、Intel Xeon Platinum 8370C、4 个 online logical CPUs、ext4 runner workspace。
- 60 组吞吐配置为 1/2/4/8 writers × CAS batch=0/fixed 5µs/adaptive 5µs × 5 轮交错；每线程 100,000 ops，100,000 keys，sync_wal=true、diagnostics=false。12 组诊断配置覆盖相同 writer 数和模式，sync_wal=true、diagnostics=true。
- 完整性核查：60/60 日志均包含初始 Put、并发写、Read、Mixed、Post-MT verify 与 clean-restart recovery。Put errors=0、Read wrong=0、Mixed errors=0、missing=0、wrong=0、Post-MT verify errors=0。恢复 verified_keys 在 1/2/4/8 writers 下分别为 250,000/400,000/700,000/1,300,000。没有发现失败日志或恢复键数不匹配。
- 每个日志的 Stats 均标记 weakly_consistent；本节不使用这些窗口统计推断精确 backlog 或瞬时维护状态。吞吐和延迟取 diagnostics=false 的端到端日志，P95/P99 为每轮采样延迟分位数再取五轮中位数；CV 为五轮吞吐 population CV。

### 持久化口径说明

- 本实验的 benchmark 参数确认为 sync_wal=true，同时 wal_sync_interval_us=10000、wal_bytes_per_sync=0。因此它是 Sync-WAL 配置路径的验证，不应被描述成每次 Put 都单独执行一次同步系统调用。
- 诊断日志的 WAL-DETAIL 显示 sync=N/A(reason=background_wal_sync)，说明该负载中的 WAL 同步由后台周期同步路径承担；显式 durable request 与后台同步的语义必须区分。
- 因此本节结果只能表述为当前 sync_wal=true + 10ms background sync interval 配置下的端到端对比，不能外推为逐请求 fsync 的吞吐，也不能与第 26 节 sync_wal=false 数据合并。

### 并发写入与 Mixed 吞吐

五轮中位数（op/s），括号为相对同一 writer 数 CAS=0 的变化：

| Writers | CAS=0 | Fixed 5µs | Adaptive 5µs |
|---:|---:|---:|---:|
| 1 | 396,834 | 282,322 (-28.9%) | 494,733 (+24.7%) |
| 2 | 389,658 | 268,044 (-31.2%) | 397,668 (+2.1%) |
| 4 | 435,003 | 327,760 (-24.7%) | 417,112 (-4.1%) |
| 8 | 258,164 | 245,698 (-4.8%) | 274,543 (+6.3%) |

50% Mixed 读写吞吐五轮中位数（op/s）：

| Writers | CAS=0 | Fixed 5µs | Adaptive 5µs |
|---:|---:|---:|---:|
| 1 | 542,354 | 361,914 (-33.3%) | 542,299 (-0.0%) |
| 2 | 389,383 | 312,492 (-19.7%) | 379,312 (-2.6%) |
| 4 | 380,975 | 333,489 (-12.5%) | 379,074 (-0.5%) |
| 8 | 167,355 | 168,649 (+0.8%) | 169,996 (+1.6%) |

### 延迟与离散程度

五轮 P95/P99 中位数（ns）；CV 为五轮吞吐 population CV：

| Writers | Mode | Write P95/P99 | Mixed P95/P99 | Write CV | Mixed CV |
|---:|---|---:|---:|---:|---:|
| 1 | CAS=0 | 5,790 / 8,471 | 4,132 / 6,280 | 18.05% | 20.29% |
| 1 | Fixed 5µs | 5,288 / 8,478 | 6,809 / 12,301 | 11.49% | 16.32% |
| 1 | Adaptive 5µs | 4,043 / 6,068 | 4,242 / 7,661 | 18.11% | 25.75% |
| 2 | CAS=0 | 12,795 / 21,364 | 14,680 / 23,039 | 4.91% | 9.27% |
| 2 | Fixed 5µs | 16,885 / 22,929 | 18,167 / 25,542 | 6.91% | 2.43% |
| 2 | Adaptive 5µs | 13,075 / 21,153 | 15,505 / 23,509 | 3.17% | 6.20% |
| 4 | CAS=0 | 18,472 / 31,176 | 32,335 / 47,946 | 3.18% | 0.93% |
| 4 | Fixed 5µs | 19,963 / 30,072 | 32,928 / 50,014 | 2.51% | 1.38% |
| 4 | Adaptive 5µs | 18,139 / 28,956 | 31,645 / 50,294 | 1.93% | 5.66% |
| 8 | CAS=0 | 157,914 / 274,777 | 154,414 / 203,786 | 9.85% | 2.24% |
| 8 | Fixed 5µs | 138,231 / 284,451 | 148,802 / 201,821 | 2.61% | 1.46% |
| 8 | Adaptive 5µs | 112,561 / 274,855 | 150,599 / 201,783 | 3.75% | 1.64% |

### Sync-WAL admission 诊断（diagnostics=1）

下表为独立诊断运行。采样间隔为 64；calls 是采样观测值，不是所有实际 wait 调用的精确总数。计数器 weakly consistent，不与吞吐日志混算。

| Writers | Mode | sampled calls | eligible | sampled wait ms | avg sampled wait ns | adaptive skips |
|---:|---|---:|---:|---:|---:|---:|
| 1 | CAS=0 | 0 | 0 | 0 | 0 | 0 |
| 1 | Fixed 5µs | 1,562 | 100,000 | 1.807 | 1,157 | 0 |
| 1 | Adaptive 5µs | 0 | 0 | 0 | 0 | 100,000 |
| 2 | CAS=0 | 0 | 0 | 0 | 0 | 0 |
| 2 | Fixed 5µs | 2,000 | 128,055 | 3.745 | 1,873 | 0 |
| 2 | Adaptive 5µs | 0 | 0 | 0 | 0 | 143,838 |
| 4 | CAS=0 | 0 | 0 | 0 | 0 | 0 |
| 4 | Fixed 5µs | 2,268 | 145,513 | 6.128 | 2,702 | 0 |
| 4 | Adaptive 5µs | 0 | 0 | 0 | 0 | 174,569 |
| 8 | CAS=0 | 0 | 0 | 0 | 0 | 0 |
| 8 | Fixed 5µs | 4,595 | 294,729 | 11.852 | 2,579 | 0 |
| 8 | Adaptive 5µs | 2,374 | 152,500 | 5.914 | 2,491 | 169,636 |

- adaptive 在 1/2/4 writers 诊断中全部跳过额外 batch wait；8 writers 时出现 wait 采样，同时仍有大量 skip。该行为符合当前 4-vCPU runner 上的 active-writer admission 设计。
- fixed 5µs 在所有 writer 数下均有 wait 采样，且 sampled wait duration 随 writer 数增加；与低并发吞吐回归方向一致。
- 8 writers 下 adaptive 的 leader contention 为 477,864，fixed 为 505,271，CAS=0 为 458,812；completion CPU-relax iterations 分别为 458,987,125、395,349,050、549,129,525；completion yields 分别为 347,589、646,522、1,042,323。该组计数来自 diagnostics=1，不能据此推导 CPU 时间或总等待时间。
- sync=N/A(reason=background_wal_sync) 表明 WAL 同步走后台周期路径；不能把本组 leader batch wait 计数解释成 fsync 次数或同步系统调用等待总量。

### 结论与决策

1. **Fixed 5µs 不应作为默认**：1/2/4 writers 的写吞吐分别下降 28.9%/31.2%/24.7%，Mixed 分别下降 33.3%/19.7%/12.5%；诊断显示 fixed 在所有 writer 数都触发额外 wait。
2. **Adaptive 5µs 在 Sync-WAL 下总体接近 CAS=0，但收益有限且依赖负载**：2/4 writers 的写吞吐变化 +2.1%/-4.1%，Mixed -2.6%/-0.5%；8 writers 写/Mixed 分别 +6.3%/+1.6%。1 writer 的写吞吐 +24.7%，但五轮 CV 达 18.11%，Mixed CV 达 25.75%，不能作为稳定收益。
3. **尾延迟信号不完全一致**：8 writers adaptive 的 Write P95 低于 CAS=0（112,561ns vs 157,914ns），但 P99 基本持平；Mixed P95/P99 也基本持平。不能把 P95 改善描述为整体尾延迟改善。
4. 单一 4-vCPU CI runner、单一 synthetic workload、五轮样本仍不足以改变生产默认。当前仍保持 wal_cas_batch_us=0、wal_cas_batch_adaptive=false；adaptive 只保留为候选，不启用默认。
5. 本轮没有测量 CPU time、上下文切换、实际设备 fsync 延迟或跨 runner 复现；也没有覆盖 wal_sync_interval_us=0 的逐请求同步语义。后续优先补充这些测量，再考虑生产配置决策。
