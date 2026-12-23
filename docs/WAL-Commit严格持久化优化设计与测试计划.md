| WC-I11 | P1（条件项） | v3 Commit marker 与 MANIFEST boundary 映射（仅在格式扩展获批时需要） | 条件性风险；默认 v2 pipeline 不引入 marker | 不纳入当前性能优化；若产品批准 crash-recovery batch atomicity，再独立立项 |ne 不引入 marker | 不纳入当前性能优化；若产品批准 crash-recovery batch atomicity，再独立立项 |ncode/legacy 逻辑 WriteBatch 边界（仅在 crash-recovery 原子性扩展时需要） | 条件性风险；默认 v2 pipeline 不引入 marker | 不纳入当前性能优化；若产品批准 crash-recovery batch atomicity，再独立立项 |ness/integrity-gate-20261213b`，commit `ab76c06903cf85246ef3bc9c2192c15eebeea1ca`
>
> 专项分支：`correctness/wal-commit-strict-durability-optimization-20261223`

## 1. 目标与边界

本工作包只优化 `sync_wal=true` 且 `wal_sync_interval_us=0`、`wal_bytes_per_sync=0` 的**严格逐批持久化**路径。每个成功返回的写入批次必须满足现有承诺：该批次的 WAL 字节已完成 Sync，且对应 MANIFEST durable-boundary 已完成持久化；进程崩溃或系统掉电恢复后，不得静默丢失已确认数据。当前 API/代码注释明确保证的是运行期 WriteBatch 可见性原子性，但没有明确承诺错误返回批次在崩溃恢复中全有或全无；本专项不得擅自扩大或改变这一语义。

主要目标是降低当前严格路径中两个持久化阶段的串行等待成本。默认保留两次屏障及其先后语义：

1. WAL 数据 `Append + Sync`；
2. `durable-boundary callback -> VersionSet::LogAndApply -> MANIFEST Append + Sync`。

优化目标不是把 strict 改成 10ms 后台同步，也不是简单删除 MANIFEST Sync。严格持久化语义、WAL/MANIFEST 兼容、恢复 fail-closed 和现有写入/Reset/轮转协议均是硬约束。

本工作包不做：默认值调整、固定等待窗口调参、降低 CRC 校验、忽略 MANIFEST 错误、把 clean-restart 测试当作掉电证明、macOS 支持、Windows 日常 CI（按现行平台策略，合并前补测）。

## 2. 当前基线与已知证据

### 2.1 代码路径

- `src/wal.cpp`：严格模式由 `budget_mode_ = sync_interval_us > 0 || bytes_per_sync > 0` 区分；strict 模式下没有后台预算同步线程。同步请求会走 WAL durable sync。
- `src/db.cpp`：DB 将 WAL metadata callback 绑定到 `CommitWalDurableBoundary(generation, segment, durable_size, last_sequence)`。
- `src/version_set.cpp` / `src/version_edit.cpp`：MANIFEST WAL durable-boundary 元数据持久化；VersionSet 状态在 MANIFEST Append+Sync 成功后发布。
- `src/wal_recover.cpp`：恢复时检查 WAL 文件长度不得小于 MANIFEST durable boundary；boundary 内损坏、CRC 错误或记录边界不完整必须拒绝打开。boundary 后的完整记录仍可解析，尾部残缺按 recovery mode 处理。
- WAL v2 磁盘记录格式有逐字节守护，既有 v2 格式不得被静默改写。

### 2.2 测量证据（仅作诊断，不作跨机器门槛）

独立严格路径诊断在 Ubuntu 26.04.1 / GCC 15.2 / Intel Xeon 6975P-C（4 logical CPUs）上完成 3 轮，CAS0、每轮 20k/线程、诊断配置另行标注：

| 线程数 | Strict Put 中位数 | Strict 并发 Writes 中位数 | 10ms 后台 Put 中位数 | 10ms 后台 Writes 中位数 |
|---:|---:|---:|---:|---:|
| 1 | 5,355 ops/s | 5,226 ops/s | 666,027 ops/s | 742,731 ops/s |
| 4 | 5,351 ops/s | 14,418 ops/s | 757,717 ops/s | 581,932 ops/s |
| 8 | 5,167 ops/s | 27,509 ops/s | 751,473 ops/s | 265,170 ops/s |

10ms 后台同步不是严格逐批持久化，不能作为等价性能对照或替代 strict。

严格路径采样归因显示 WAL Sync 与 Durable Boundary 两阶段占写路径测量阶段总和约 99%；单线程平均 WAL Sync 约 86.3us/record，durable-boundary callback 约 90.2us/record。8 线程平均 batch 约 4.05 records，两个阶段的摊销成本约 20.4us 和 14.1us/record。采样统计是弱一致诊断值，不能将包含重叠等待的 completion-wait 再与阶段耗时简单相加。

### 2.3 已知 CI 结果及失败分类

- 严格同步扩展实验 #1636（run `51253012859`）Linux GCC 失败原因是严格同步 8-thread/fixed5 的单次 benchmark 超过 5 分钟 timeout（exit 124）；Linux TSan 成功，Windows 跳过。它没有完成 60 组完整矩阵，不能作为性能结论。
- WriteBatch 诊断 #51259775631（run `51259775631`）Linux GCC 在 shell 中因管道续行语法错误（`syntax error near unexpected token '|'`，exit 2）而失败；Linux TSan 成功，Windows 跳过。该结果是 CI 脚本错误，不是库正确性失败，也没有产生可用的 WriteBatch A/B 数据。
- 因此本分支必须修正实验运行时限和 shell 管道脚本，再运行完整专项矩阵。不得将上述失败标记为实现失败或测试通过。

### 2.4 首轮代码审查新增发现

对 `WAL::AppendBatch`、`AppendInternal`、CAS/legacy leader drain 与 `FlushBatch` 的调用路径核对后，发现一个会直接影响 Commit 格式实现的结构事实：

- legacy 非 direct-encode 路径的 `pending_` 以调用 ticket 保存多个写者的编码块；一个物理 FlushBatch 可以拼接多个调用者的块。
- direct-encode 路径将多个调用者的编码记录连续拼入 `active_buf_`，当前缓冲只保留记录数与最后 sequence，不保留每个逻辑 Append/AppendBatch 的边界。
- CAS 路径的队列节点粒度是 WAL record；`AppendBatch` 会连续预留并链接多个 record 节点，但当前节点没有持久化的逻辑 batch identity / end-of-batch 标记。
- 因此当前物理 group-commit batch 与调用方逻辑 WriteBatch 不是同一个概念。多个独立 DB Write/WriteBatch 可被一个物理 Sync 合并；反过来，一个逻辑 WriteBatch 也可能由多个 WAL record 组成。

**实现影响（P0）**：Commit marker 必须保留每个逻辑写批次的边界，同时允许多个逻辑批次共用一次物理 WAL Sync。不能简单地在每个 FlushBatch 末尾追加一个 marker，否则它只能标识物理 leader 批次，无法保证 DB API 的逻辑批次原子性；也不能在每条 WAL record 后都追加 marker，否则会增加写放大并改变聚合模型。

因此 WC-1/WC-2 必须在 CAS、legacy、direct-encode 三条入队路径中统一传递不可变的 batch descriptor（至少包含 batch ID、first/last sequence、record count、数据摘要及逻辑批次结束位置），由 leader 按原入队顺序编码 Commit marker。一个物理 FlushBatch 可包含多个完整逻辑 Commit marker，随后执行一次 WAL Sync；所有对应等待者只有在该次 Sync 及所需的持久化证明完成后才能成功返回。

**新增必测场景**：
- 两个或多个并发 WriteBatch 的记录在同一物理 FlushBatch 中聚合，但恢复后必须按各自 Commit marker 保持原子提交边界；
- direct-encode 与 legacy 编码输出的逻辑 Commit 序列完全一致；
- CAS 批量预留、编码失败/abandon、队列 hole、leader 接管时不得生成错误或缺失的 Commit marker；
- 一个物理 Sync 覆盖多个逻辑 Commit 时，任一逻辑批次不能被部分应用；Commit marker 的 sequence/count/digest 必须与它所覆盖的连续记录精确匹配。

### 2.5 第二轮审查：恢复粒度、失败结果与持久化边界

继续逐段核对 `WAL::AppendBatch`、`WAL::DrainCas`、`WAL::FlushBatch`、`WAL::Recover` 以及 DB 的 WAL replay 后，确认以下实现事实：

- legacy `AppendBatch` 在 `pending_` 中以一个 `PendingWrite` 保存整次调用；direct-encode 路径虽然把该调用的所有记录连续编码到线程本地缓冲，但合并到 `active_buf_` 后只保留记录数和最后 sequence；CAS `AppendBatch` 则为每条记录分配一个 MPSC 节点，批次只在一次 `TryPushReserveBatch` / 连续 Link 的执行期间存在，节点本身没有 batch-end 标志。
- CAS `DrainCas` 与 legacy `FlushBatch` 都按可刷出的物理前缀执行一次 Append(+Sync)，完成状态按物理批次结果发布。物理批次可以包含多个独立调用；CAS 物理批次还可能在队列节点层切分。
- `WAL::Recover` 目前把每条合法 v2 记录独立解码为 `Record`，没有逻辑 batch/commit 解析状态；DB Open 随后逐条调用 `ApplyWrite`。因此仅凭当前 WAL v2 记录格式，恢复端无法知道哪些连续记录属于同一次 `WriteBatch`。
- `DB::WriteInternalT` 在 WAL 调用成功后才把整批应用到 MemTable，并在该调用范围内处理完成序列区间；这保证正常运行时的写入路径顺序，但不能替代恢复端的批次边界信息。
- `FlushBatch` / CAS drain 的顺序是 WAL Append、WAL Sync（strict 或显式 sync）、释放 WAL I/O 锁，再调用 `CommitDurableBoundary`；DB 回调进一步经 `wal_metadata_mu_` 和 `VersionSet::LogAndApply` 追加并 Sync MANIFEST。回调失败会使 WAL 写调用失败并设置 sticky error，但 WAL 数据 Sync 可能已经成功，因而调用方得到错误时，重开后仍可能重放该 WAL 后缀。该结果必须定义为“提交结果不确定”，不能误报为“确定未提交”。
- MANIFEST durable boundary 校验的是文件字节长度与该边界处最后一条 WAL record 的 sequence；它保护已登记前缀的完整性，但本身不描述逻辑 WriteBatch 的 first/last/count/digest，也不能让恢复端识别同一逻辑批次是否只恢复了部分记录。

**P0 结论**：Commit marker 不是单纯的性能标记，而是恢复端建立逻辑提交原子性的必要协议元素（如果产品契约要求 WriteBatch 在崩溃恢复中全有或全无）。新协议必须在恢复解析层先验证完整 Commit，再把该 Commit 覆盖的全部数据记录作为一个逻辑单元交给 DB 应用；不能继续把每条 v2 record 无条件独立重放。对于没有 Commit marker 的旧 v2 WAL，必须保留旧版逐条 replay 语义，除非存在明确、持久化且可验证的格式迁移边界。

同时需要区分三类结果，不可混为一谈：

1. **已确认**：调用成功返回，严格模式要求该逻辑批次及协议要求的持久化证明均已完成。
2. **明确失败且未写入**：在序列分配/任何 WAL 字节写入之前失败。
3. **结果不确定**：WAL Append/Sync 或 MANIFEST callback 已经部分/全部产生持久化副作用，但后续步骤失败或返回错误；恢复必须按磁盘上的有效提交证明裁决，调用方不得假定“错误即未生效”。

新增测试要求：
- 多记录 `WriteBatch` 在最后一条记录前被截断、在所有数据记录后但 Commit marker 前被截断、Commit marker 自身部分写入：恢复不得只应用该批前缀；
- 同一物理 Sync 中包含多个逻辑 batch 时，某个 marker 缺失/损坏不能让其前面的完整 batch 被误删，也不能让 marker 后的不完整 batch 被应用；
- WAL Sync 成功但 MANIFEST callback 失败、MANIFEST Append 成功但 MANIFEST Sync 失败、回调抛异常：核对 API 返回、sticky error、重开恢复和 sequence high-water，覆盖“结果不确定”；
- direct-encode、legacy、CAS 单条 Append 与多记录 AppendBatch 均生成相同的逻辑 Commit 边界；
- 旧 v2 WAL fixture 无 marker 时仍按原有兼容语义恢复，不得误把旧记录解释成 v3 Commit 数据。

### 2.6 第三轮审查：DB 可见性、代际生命周期与锚点格式

本轮继续审查 `DB::WriteInternalT`、`WAL::StopAndSync`、`WAL::RetireGeneration`、`DB::RotateMemtable`、`VersionSet::AppendEditLocked`、`WriteSnapshotLocked` 与 checkpoint/完整性验证路径，确认：

- DB 正常写入的顺序是 WAL append 成功后，按逻辑调用遍历全部 entries 执行 `ApplyWrite`，最后才调用 `CompleteSequenceRange(first,last)` 发布连续完成水位。读侧快照以完成水位为上界；因此运行期不会在整个逻辑批次应用完成前发布该批的完成水位。若 MemTable 应用中途异常，DB 设置 `memtable_apply_failed_`、冻结写入并保留活动 WAL，重开恢复。
- 但恢复路径先由 `WAL::Recover` 收集每条完整 record，再由 DB 逐条 `ApplyWrite`。若一个逻辑批次的前若干条 record 完整、后续 record/Commit 缺失，当前 tolerate-tail 逻辑会把完整前缀交给 DB，重开成功后可能只恢复逻辑批次前缀。Commit 协议必须在 Open 发布首个 SuperVersion 之前验证逻辑批次完整性。
- `WAL::RetireGeneration` 先关闭 writer admission，等待写者/leader/队列排空，再 `StopAndSync`（join 后台同步线程并执行幂等 `FinalSync`），最后验证新代际的 generation、路径、空文件、配置与 sequence 不重叠。退役失败时旧代际 fail-closed；DB 也会冻结 SuperVersion 发布。新代际在轮转前已创建并通过 MANIFEST `kCreate` 登记，因此失败路径可能留下一个完整的空代际，恢复必须保留现有代际状态机语义。
- `WAL` 析构函数无法向上传播最终同步错误；代码明确要求需要淘汰活跃代际的调用方先显式 `StopAndSync` 并检查结果。新协议不能把 Commit 状态的最终裁决寄托在析构函数。
- `VersionSet::AppendEditLocked` 在 MANIFEST Append 或 Sync 失败/抛异常时置 `commit_state_uncertain_`，阻止后续元数据提交；`WriteSnapshotLocked` 将 WAL tracking、generation/segment 高水位和 durable boundary 一并写入新快照，Sync 文件和目录后再原子切换 CURRENT。新 WAL 格式的 feature/version、Commit high-water 或摘要若成为恢复必需状态，也必须进入 snapshot，不能只存在于旧 MANIFEST 的增量记录。
- checkpoint 会在同一检查点边界复制 MANIFEST/CURRENT 与 WAL 文件；DB 完整性验证也复用 WAL 恢复/边界检查。因此新 Commit 格式必须同时被正常 Open、只读 Open、point-in-time recovery、checkpoint restore 和 VerifyIntegrity 接受，不能只改普通恢复入口。
- 当前 MANIFEST durable boundary 的 `durable_size` 指向 WAL 字节偏移，`last_sequence` 指向该偏移处已提交的数据序号。若边界落在 Commit marker 之后，解析器必须把 marker 的结束偏移映射回其覆盖的 last sequence；若落在数据 record 与 marker 之间，则不能把该逻辑批次视为完整提交。旧 v2 边界语义必须保持不变。
- 当前每个物理 WAL FlushBatch/显式 Sync 完成后只调用一次 durable-boundary callback；多个逻辑写者已可共享一次 WAL Sync 和一次 MANIFEST boundary commit。回调由 `wal_metadata_mu_` 串行化，并拒绝 durable size/sequence 不一致或倒退；因此性能优化要区分“减少每个物理组提交的屏障数”和“提高组内批次数”，不能把现有 group commit 的收益重复计算。

**本轮结论**：WC-I05 已完成主要生命周期路径的静态审查，但跨段 batch 的协议仍未定。第一版应禁止一个逻辑 batch 跨 WAL segment/generation；轮转必须只在逻辑 batch 边界发生。若未来允许跨段，必须另行设计跨段 Commit 与多段 durable boundary 的原子恢复协议。

新增测试要求：
- 完整逻辑 batch 的 WAL 已 Sync，但 MemTable 应用在中途注入异常：当前实例冻结，重开后整批恢复且完成水位不提前发布；
- 截断在 batch 内任意数据 record、Commit marker、marker 后 padding/next record：Open/tolerate/absolute/point-in-time 模式均按已定义批次边界处理；
- segment seal、generation rotate、Close/StopAndSync 与并发 AppendBatch 竞态：不得拆分逻辑批次，不得丢失最后一个 Commit，不得复用 sequence；
- MANIFEST snapshot rewrite、CURRENT 切换、checkpoint/restore、VerifyIntegrity：新旧格式 feature/high-water/Commit digest 一致；
- MANIFEST durable boundary 分别位于 v2 record 末尾、v3 data record 末尾、v3 Commit marker 末尾时，字节偏移与逻辑 last sequence 校验正确。

### 2.11 第六轮审查：WriteBatch 同步模式参数未真正生效

检查 `benchmarks/bench_wb.cpp` 后发现，前一轮修复只修正了 Bash 续行，但 benchmark 本身把 `wal_sync_interval_us=10000`、`wal_bytes_per_sync=1048576` 写死，且不读取 workflow 传入的 `LSM_BENCH_WB_*` 环境变量。因此此前新增的 strict/background 两组实际上都会走 10ms budgeted background sync，不能作为严格持久化对照。

本轮修正：

- `lsm_bench_wb` 新增可选第 6/7 参数：`wal_sync_interval_us` 与 `wal_bytes_per_sync`；不传参数时保持旧默认值，兼容已有基准调用。
- strict 组明确传 `0 0`，且 `sync_wal=1`，即每个 DB WriteBatch 返回前 WAL Sync；background 组传 `10000 1048576`。
- benchmark 输出的 `sync_policy` 根据实际配置打印 `strict_per_batch` / `budgeted_background` / `disabled`，便于从日志核验，不再把所有 sync_wal=1 误报为 background。
- workflow 不再传递无效环境变量，直接把同步参数作为 CLI 参数传入。
- 增加参数范围校验；`sync_wal=0` 时只接受 `0 0`，避免把关闭 WAL Sync 的配置伪装成持久化策略。

本轮涉及 benchmark 代码和 workflow，必须进行 Linux GCC 编译及 WriteBatch 专项 CI 验证；Windows 仍按当前阶段约定跳过。此前的 54 组诊断没有产生有效 strict/background 对照数据，必须以修复后的新结果为准。

### 2.12 修复后专项验证触发

修复 `bench_wb.cpp` 的同步策略参数后，使用提交消息标记 `[run-strict-sync-writebatch-diagnostic]` 触发 Linux GCC 完整构建及 54 组 WriteBatch 专项矩阵。该轮日志必须逐组核验打印的 `sync_policy`、`wal_sync_interval_us`、`wal_bytes_per_sync` 与实际传参一致；strict 组必须是 `strict_per_batch / 0 / 0`，background 组必须是 `budgeted_background / 10000 / 1048576`。在 run 完成并检查 artifacts 前，不把该专项标记为验证通过。TSan 常规 smoke 由同一 workflow 执行；Windows 仍跳过。

### 2.7 CI #1645 验证结果

- Linux GCC Release：全目标构建成功；回归（含磁盘格式守护）通过；`lsm_tune` quick smoke、`lsm_soak` write-path profile smoke、measurement benchmark smoke 通过。
- Linux TSan Debug：并发/WAL/快照/DB 数据完整性构建与 smoke 通过。
- Windows MSVC：skipped（本阶段按约定暂不执行）。
- 严格持久化 writer scaling、WAL CAS tuning、其他性能 A/B 矩阵均 skipped；本次是文档提交触发的常规 CI，不构成严格持久化性能验证。
- Run #1645：`51263034153`，结论 success；artifact `17634015715`。本次没有修改生产代码。

### 2.8 历史 CI 诊断脚本修复（本轮）

回读 #51259775631 与 #51253012859 的完整 Linux GCC job 日志后，确认两项失败均发生在实验入口，不是库正确性回归：

- WriteBatch 诊断：原 workflow 将多行命令续行符重复转义，Bash 在管道符处报 syntax error（exit 2），诊断没有运行。当前分支已加入独立 marker 触发的诊断步骤，采用输出文件重定向后再 cat 的方式，避免 /usr/bin/time 与多行 pipeline 的续行歧义；仍保留 3 轮、1/4/8 writers、batch 1/16/64、strict 与 10ms background 两种不同语义配置。
- 严格同步扩展矩阵：#51253012859 的 8-thread/fixed5、100k/线程样本超过单组 5 分钟 timeout（exit 124）。当前 workflow 将该专项矩阵每线程工作量降为 20k，保留 5 轮交错顺序、1/2/4/8 writers 和三种 CAS window 配置；每组仍保留 5 分钟保护上限与 CPU/RSS/context-switch 采样。该矩阵用于 CAS wait-path 诊断，不替代后续 WAL Commit 新旧协议 A/B。
- 本轮只修改 workflow 与本计划文档，不改生产代码。按要求不触发编译、CTest 或性能实验；后续在明确触发对应 marker 后才运行专项诊断。workflow 的实际 GitHub Actions 执行结果仍待验证。

### 2.9 第四轮审查：WriteBatch 契约与无格式变更优化方向

继续核对当前分支的 `include/lsm/db.h`、`include/lsm/write_batch.h`、`src/db.cpp` 与恢复实现，发现需要收敛此前 Commit marker 方案的适用范围：

- DB 门面注释明确说明：读路径以连续完成水位避免并发批次乱序完成时暴露部分 WriteBatch；这是运行期可见性保证。
- WriteBatch 类型注释说明 DB::Write 负责原子性，并指出 WAL 记录与逐条 Append 的磁盘字节一致、恢复逻辑无需改动；这并未定义崩溃恢复时错误返回批次的事务原子性。
- 当前恢复端按完整 WAL record 逐条 replay。对于 WAL 已写入/Sync 但 MANIFEST callback 失败的调用，API 返回错误而磁盘可能已有副作用，属于结果不确定；现有恢复行为允许恢复有效 WAL 前缀。若引入 Commit marker 并丢弃无 marker 的记录，会改变这一历史行为与磁盘协议。
- 因此，WC-I09/WC-I10 中 batch descriptor、Commit marker 和“错误批次恢复全有或全无”要求，只有在产品明确要求崩溃恢复事务原子性时才是必须项；它们不能作为本次性能优化的默认前置条件。

**当前保守决策**：第一轮优化保持 WAL v2 字节格式与逐条恢复语义，不新增 Commit marker，不改变错误返回后的不确定结果裁决，不删除 WAL Sync 或 MANIFEST durable-boundary Sync。优先研究把“WAL group N 的 MANIFEST boundary commit”与“后续 WAL group N+1 的 Append/Sync”流水化：调用者仍必须等待自己所覆盖的 boundary commit 成功后才能返回成功；metadata boundary 必须按 generation/segment/size/sequence 单调提交，任何失败仍 fail-closed。该方案的主要潜在收益是多写者下跨 group 的阶段重叠，单线程 strict 不承诺获得收益。

流水化设计必须证明：WAL 文件 Append/Sync 的物理顺序不变；较新 boundary 只有在其覆盖的 WAL 前缀 Sync 成功后才能提交；旧 callback 晚到时只能幂等忽略，不能倒退；每个等待者拿到与其 ticket/sequence 区间对应的 boundary 成功或原始错误；Reset/Rotate/Close 必须排空 WAL 队列和 metadata commit 队列；metadata 线程异常、MANIFEST sticky error 与对象析构均不得遗留悬挂 waiter。若这些条件不能在 CAS 与 legacy 两条路径同时满足，则先缩小实现范围，不得用弱化同步语义换吞吐。

### 2.10 第五轮审查：当前 leader 生命周期对两阶段流水化的约束

对当前分支 `src/wal.cpp` 的 `FlushBatch`、legacy leader 主循环、`DrainCas` 与 `src/db.cpp::CommitWalDurableBoundary` 再次核对，确认流水化不能只把 callback 移到线程池就完成：

- legacy 路径中 `FlushBatch` 在 `io_mu_` 外执行 WAL Sync，随后同步调用 `CommitDurableBoundary`；只有整个 `FlushBatch` 返回后，Append 主循环才重新持有 `mu_`、清理批缓冲、释放 `leader_active_` 并发布 `flushed_ticket_`。因此当前下一批 leader 被 MANIFEST callback 串行阻塞。
- CAS 路径中 `DrainCas` 在 WAL Sync 后直接调用 `CommitDurableBoundary`；callback 返回后才更新 `cas_flushed_seq_`、设置节点 `done`、释放节点引用并结束 drain。外层直到 `DrainCasGuarded` 返回才释放 `cas_leader_`。因此 CAS 下一批也被 metadata commit 串行阻塞。
- WAL Append/Sync 由 `io_mu_` 串行化；但若释放 `io_mu_` 后才把 boundary descriptor 入队，group N+1 可能先于 group N 把 descriptor 放入队列。必须在 Sync 顺序的线性化点分配单调 sync-order，并确保 metadata worker 按该顺序提交；不能依赖线程调度顺序。
- CAS 节点目前由 `cas_hold_head_/tail_` 与 ref 计数保护，直到 boundary callback 返回后才标记 done/recycle。若提前释放 CAS leader，必须把节点所有权/引用安全转移到 completion descriptor，不能让 producer 读到已回收节点，也不能让后续 drain 重复消费。
- metadata worker 一旦 MANIFEST Append/Sync 失败，必须 sticky fail-closed；此前已 WAL Sync 但尚未 boundary commit 的批次均不得成功返回。worker 失败后队列中后续 descriptor 的结果、已完成 WAL Sync 的不确定副作用、WAL admission 停止点必须明确定义。
- RetireGeneration/StopAndSync/Close/Reset 必须同时等待 WAL I/O leader 与 metadata queue 排空；segment seal、generation publish/obsolete callback 与 durable-boundary callback 必须有统一顺序，避免跨 segment 的 boundary 被提前提交或遗漏。

**当前结论**：流水化在架构上有明确的潜在收益，但属于 WAL completion 状态机重构，不是局部移动 callback。下一步先设计 sync-order、descriptor 所有权、waiter 完成、sticky failure 与 shutdown 协议，再统一实施 legacy/CAS 两路径；未完成上述证明前不改生产代码。

### 2.13 第七轮审查：completion descriptor 与顺序队列协议

基于当前 WAL/DB 锁结构，形成可实施的协议草案。该协议仍保留 WAL v2、WAL Sync 和 MANIFEST durable-boundary Sync，不改变 API 的成功返回条件。

**Descriptor 结构与分配时机**

每个需要 MANIFEST durable boundary 的物理 Sync group 使用一个不可变完成描述符，至少包含：

- `sync_order`、generation、segment、durable_size、last_sequence；
- legacy 的 `first_ticket/last_ticket`；
- CAS 的 `first_sequence/last_sequence`、批内节点链首尾和节点数；
- WAL Sync 结果/ready 状态、完成通知（promise/future 或等价无分配等待对象）；
- intrusive `next` 指针，供队列以 `unique_ptr` 链接，入队不再分配内存。

Descriptor、通知状态和 CAS 节点引用必须在 WAL Append/Sync 前准备好。不能在 WAL 已经 Sync 成功后再因 `make_shared`、vector 扩容或 queue node 分配失败而丢失 boundary 请求。队列采用 intrusive FIFO，入队只移动所有权，不分配节点。

**全局顺序线性化**

- 同一活动 segment 的普通严格写入仍由 `io_mu_` 串行化 Append + Sync。Sync 成功后，必须在释放 `io_mu_` 前分配 `sync_order` 并把 descriptor 入 FIFO；后续 Sync 不可能越过前一 descriptor 的入队点。
- 编号 WAL 的封段 Sync 在 `SealActiveSegment` 中发生于新 segment 已可写之后，不能简单在封段 Sync 返回后才排队。必须在持有 `mu_ -> io_mu_`、交换活动句柄并向新 segment 开放写入之前，先保留一个 FIFO descriptor 位置；旧 segment 的 Sync 在锁外执行，完成后将该 descriptor 标记 ready。metadata worker 遇到 FIFO 头部尚未 ready 时等待，不得越过它提交后续 segment 的 boundary。
- `SyncFileInPlace` 在 `io_mu_` 内完成 Flush/Sync，可在释放锁前直接入队。FinalSync/StopAndSync 必须等待此前及最终 Sync 对应的所有 descriptor 完成。
- `publish_segments` 仍在 segment 被新写者使用前完成；generation retire/obsolete 必须等旧 WAL 的 boundary 队列完全排空。现有 `wal_metadata_mu_` 仍是 DB/VersionSet 元数据串行化锁；worker FIFO 是 WAL 内部顺序保证，二者职责不同。
- 现有 `CommitWalDurableBoundary` 对旧 boundary 的幂等忽略和 size/sequence 双维单调校验保留为防御层，不能依赖它修补正常路径的乱序。

**双水位与调用者完成语义**

- legacy 增加独立的 WAL-synced ticket 水位；现有 `flushed_ticket_` 保持“boundary 已提交、调用者可成功返回”的含义。leader 在 descriptor 入队后即可释放 `leader_active_`，新 leader 可处理后续 group；旧 ticket waiter 只能等待 boundary committed 或 sticky failure。
- CAS 增加独立的 WAL-synced sequence 水位；下一次 `DrainCas` 从该水位之后继续消费，不能继续用 boundary committed 的 `cas_flushed_seq_` 作为下一批起点。现有 `cas_flushed_seq_` 继续代表可返回成功的持久化完成水位。
- CAS descriptor 对批内每个节点额外持有一个引用，再把节点链从 `cas_hold_head_` 转交给 descriptor。worker 在 boundary 成功/失败后写入 `ok`，以 release store 发布 `done`，再释放 descriptor 引用；producer 仍持有自己的引用，MPSC sentinel 的保留引用独立处理。descriptor 仅按节点数遍历，不能假设批尾 `next` 永远不再被 producer 更新。
- 物理 group 内所有 legacy ticket/CAS node 只有在其覆盖的 MANIFEST boundary 成功后才能完成。非严格/预算模式不创建严格 boundary waiter，维持原有语义。

**失败传播、背压与线程生命周期**

- worker 每次只在不持有队列锁时调用 DB callback；callback 返回后再发布完成水位。worker 不持有 boundary queue mutex 调用 `VersionSet`，也不在回调期间持有 `io_mu_`。
- 第一个 boundary callback 失败成为 WAL sticky error。该 descriptor 和队列中所有后继 descriptor 均以同一首个错误完成；后继不再尝试写 MANIFEST。已经 WAL Sync 的 group 仍是结果不确定，任何 waiter 都不得收到成功。
- descriptor 队列必须有界，初始上限建议 8 个在途 group。legacy/CAS leader 选定物理 group 后、开始该 group 的 WAL Append/Sync 前预留一个 slot；达到上限时 leader 保持当前批次所有权，但不持有 `mu_`/`io_mu_`，等待 worker 释放 slot。封段路径也要在切换活动文件前预留 slot，避免队列满时留下无法排队的已封段。非 leader writer 不逐个预留 slot，避免组内每个写者都占用一个 completion 名额。
- WAL 构造时启动 metadata worker；线程创建失败作为 WAL open/初始化错误返回。worker 由 WAL 持有，DB::Impl 当前声明顺序为 `VersionSet versions_` 在 `std::unique_ptr<WAL> wal_` 之前，故 WAL 析构先于 VersionSet 析构。WAL 析构必须先停止新任务、排空/失败全部 descriptor、唤醒所有 waiter，再 join worker。
- `StopAndSync` 先关闭/等待 writer admission 和 WAL I/O，再执行 FinalSync，最后等待 boundary 队列 drain；`RetireGeneration` 只有在这一步成功后才能交接新代际。worker 失败时所有等待者必须被唤醒，不能依赖析构阶段传播错误。
- 锁序约束：生产者可在 `io_mu_ -> boundary_queue_mu_` 下完成 descriptor 入队；worker pop 后立即释放 queue mutex，再调用 DB callback（其内部锁序是 `wal_metadata_mu_ -> VersionSet`），最后独立更新 WAL waiter 状态。worker 不得在持有 queue mutex 时获取 `mu_`、`io_mu_` 或 `wal_metadata_mu_`，避免形成反向锁序。

**实施前置条件**：先为普通严格 group、CAS group、sealed segment group 分别定义可注入的状态转移点；用 deterministic barrier 测试证明 FIFO 预留顺序、worker 暂停期间后续 WAL group 可继续 Sync、队列满时 admission 有界阻塞、callback 失败时所有已排队 waiter 均被唤醒。以上证明完成后才开始 WC-2 生产代码改造。

现有 `tests/test_wal_recovery.cpp::case53`（B18）专门验证旧实现允许段1 boundary 先于段0 callback 提交，当前断言顺序为 `[1,0,...]`。引入 FIFO reservation 后必须将该用例改造成流水化测试：暂停 worker 处理段0 descriptor；另一个线程在段1 完成 WAL Sync 并入队；通过 queue-pending test hook 确认段1 descriptor 已排队且 API waiter 尚未返回；释放 worker 后断言 callback 顺序为 `[0,1,...]`、两个调用都成功、重开恢复两条记录。不能继续保留旧的 `[1,0]` 断言，否则测试会因预期语义变化而误报或死锁。

新增故障用例覆盖：worker callback 失败后当前及后继 descriptor 全部返回首个 sticky error；StopAndSync 在队列非空时等待；析构前所有 waiter 被唤醒；slot 上限被占满时新 leader 等待而不持有 WAL 内部锁；sealed descriptor 未 ready 时后续 segment descriptor 不得越过。

## 3. 关键设计问题：Commit 证明与 MANIFEST 边界

显式 WAL Commit marker 仅是一个候选方向，不是当前默认实施决策。只有产品明确要求 WriteBatch 在崩溃恢复中也全有或全无时，才继续评估该格式变更。若启用，数据记录与 Commit 记录需先完整 Append，再执行 WAL Sync；Commit 记录可包含：

- 格式版本与记录类型；
- batch/transaction ID；
- first/last sequence；
- record count；
- 覆盖该批次数据记录的 digest/CRC；
- 前一 Commit 的链式摘要（用于检测批次顺序、重复、断链）；
- Commit 记录自身 CRC。

恢复时只应用具有完整、校验通过 Commit 记录覆盖的批次；没有完整 Commit 记录的尾部批次视为未提交。所有长度、序号、计数、CRC、digest、前驱关系均须严格验证。

**但 Commit 记录不能自动等价于当前 MANIFEST durable boundary。** 如果恢复只依赖 WAL 内部的尾部 Commit 记录，单纯的进程/机器崩溃可由“完整 Commit marker = 已提交”协议处理；但在已确认数据随后发生文件截短、尾部 Commit marker 丢失或存储介质损坏时，WAL 自身无法证明丢失的尾部曾经被确认。当前 MANIFEST boundary 提供独立于 WAL 文件内容的已确认前缀锚点。只删除每批 MANIFEST Sync 会改变这项检测能力。

因此实现前必须完成以下设计判定：

1. **持久化承诺定义**：严格模式承诺范围是否是操作系统/文件系统成功完成 WAL Sync 后的掉电恢复；还是还要求在 WAL 文件后续被截短/静默损坏时，仍能识别曾确认但已丢失的尾部。
2. **证明链**：若需要保留第二项能力，必须提供独立于活动 WAL 尾部、且不再引入每批第二次 Sync 的可信锚点方案；否则不得声称与当前 MANIFEST durable boundary 完全等价。
3. **兼容路径**：旧 WAL v2 与现有 MANIFEST tag 7/8/9 必须继续读取；新格式需显式版本/feature 标记，不能通过猜测文件内容启用。
4. **提交发布顺序**：Commit Sync 失败、写入部分成功、回调失败、MANIFEST 失败、segment seal、generation rotate、Reset、Close 等状态必须定义清楚；不得把不确定提交错误当作成功。

当前默认方案是保留双屏障与独立 MANIFEST 锚点，优先评估跨 group 流水化：group N 的 WAL Sync 完成后排入有序 boundary 队列，WAL leader 可继续处理 group N+1；metadata worker 依次持久化 N 的 boundary，而 group N 的调用者仍等待其 boundary 完成。若无法证明此流水化在 CAS/legacy 两路径、故障与生命周期下安全，则保持现状，不以删除 MANIFEST Sync 作为替代。任何语义降级必须单独列为产品决策，不能作为性能重构的隐式副作用。

## 4. 目标架构与状态机草案

### 4.1 写入批次状态

`Prepared -> WALAppended -> WALSynced -> BoundaryQueued -> BoundaryCommitted -> Published -> Returned`

失败态：

- `AppendFailed`：本批未提交，错误返回；后续写入按 WAL sticky-error/恢复策略处理。
- `WalSyncFailed`：提交结果不确定或失败，必须 fail-closed；不得向调用方返回成功。
- `BoundaryCommitFailed`：不返回成功，设置 sticky error/fail-closed；WAL 已 Sync 时 API 结果仍可能不确定，恢复按磁盘锚点裁决。
- `Close/Rotate/Reset`：必须等待在途批次完成或明确失败，再封存当前代际。

状态转移必须有唯一线性化点，明确 WAL ticket、WAL Sync、ordered durable-boundary commit、sequence high-water 与 DB 可见性发布的先后关系。Commit marker 只在单独批准的崩溃恢复事务原子性扩展中启用。

### 4.2 WAL 格式

- 默认保持现有 WAL v2 字节格式、golden tests 与逐条恢复语义，不新增磁盘格式。
- 仅当明确批准 crash-recovery WriteBatch 原子性扩展时，才定义 v3 envelope/feature bit、Commit record、digest 链、旧版本读写策略与迁移边界；未知记录不得被旧解析器误读为普通用户数据。
- 格式扩展若获批准，必须验证 batch ID、sequence 连续性、record count、数据摘要、前驱摘要和自身 CRC，并覆盖跨 segment/generation 与 snapshot/checkpoint。
- 当前流水化优化只需传递不可变的 completion descriptor（ticket 范围、generation、segment、durable_size、last_sequence、WAL Sync 结果），不把它编码到 WAL 文件。

### 4.3 MANIFEST 交互

- MANIFEST 仍是 generation/segment 生命周期、replay floor、obsolete 和 sealed-segment 元数据的权威来源。
- 只有经过验证的方案才可减少活动 WAL 每批 durable-boundary 的 MANIFEST Sync。
- Segment seal 时必须先确保所有已排队 WAL Sync 与 durable-boundary commit 排空，再持久化 seal 元数据；之后才可发布下一 segment 或 obsolete 旧 generation。
- Open 时继续验证 MANIFEST 中 generation/segment 集合、文件存在性、长度下限与现有 durable boundary；默认不引入 Commit 链校验。
- 对活动 segment 的恢复上限和未封存尾部策略必须明确；不能把 MANIFEST stale boundary 与未确认 WAL tail 混为一谈。
- MANIFEST Append/Sync 的错误、部分写、重放重复 edit、snapshot rewrite、CURRENT 切换均纳入故障矩阵。

### 4.4 API / 模块职责

- WAL 负责记录编码、顺序 Append/Sync、ticket 完成状态与有序 durable-boundary 请求排队。
- DB 负责把 WAL Sync completion 与逻辑写调用 ticket 对应起来，只有 boundary commit 成功后才允许严格模式调用返回成功。
- VersionSet 负责 generation/segment/replay-floor 的权威元数据状态机；metadata commit worker 不直接依赖 WAL 内部 buffer。
- 使用小型不可变 completion descriptor 传递状态；避免 WAL 直接持有 VersionSet 具体类型，继续保持依赖方向清晰。
- metadata callback 不得在 WAL 内部锁下执行 MANIFEST Sync；Reset/Rotate/Close 必须排空两级队列并传播错误。

## 5. 集中实施工作包

按依赖顺序实施；同一批次的实现、测试、文档和测量尽量一次性完成后再提交。

| ID | 优先级 | 工作包 | 主要内容 | 依赖 |
|---|---|---|---|---|
| WC-0 | P0 | 契约与不变量审查 | 固定现有 strict 承诺与 uncertain-result 语义；确认 WAL Sync、MANIFEST boundary、ticket 和可见性发布顺序 | 无 |
| WC-1 | P0 | 双阶段完成协议设计 | 设计 WAL Sync 完成与 ordered boundary commit 解耦；每个 waiter 仍等待自身 boundary | WC-0 |
| WC-2 | P0 | WAL leader / completion pipeline | CAS 与 legacy 路径释放 I/O leader 与 metadata completion 解耦；有序 descriptor、结果传播、sticky error | WC-1 |
| WC-3 | P0 | DB / VersionSet 集成 | boundary worker/队列、generation/segment monotonicity、snapshot、Reset、Rotate、Close/Destroy、只读 Open | WC-2 |
| WC-4 | P0 | 故障注入与恢复兼容 | WAL Sync 失败、MANIFEST Append/Sync 失败、callback 乱序/重复、queue shutdown、v2 recovery 不变 | WC-1..3 |
| WC-5 | P1 | 并发与生命周期 | CAS/legacy writer、MPSC/leader-follower、Reset admission、close/rotate、并发读写、TSan | WC-2..4 |
| WC-6 | P1 | 测量与性能 A/B | strict Put/WriteBatch、线程扩展、跨 group overlap、CPU/系统调用/上下文切换/延迟、诊断开销 | WC-2..5 |
| WC-7 | P1 | 文档与 API 稳定性 | 保持 v2 格式与当前 API 结果语义；记录流水化状态、错误语义与性能适用范围 | WC-1..6 |

## 6. 测试方案

### 6.1 单元与格式测试

- WAL v2 原始字节 golden test 保持不变；Append/AppendBatch 编码与既有逐条 Append 结果一致。
- completion descriptor 的 generation/segment/ticket/size/last_sequence 范围校验；重复、倒序、跳号与溢出拒绝。
- Commit marker 的编码/解码测试仅在单独批准 v3 协议时启用。

### 6.2 恢复与持久化故障注入（P0）

对每个逻辑 batch 在下列位置注入进程崩溃/模拟掉电/IO 故障：

1. 数据记录 Append 前、部分 Append 后、完整 Append 后；
3. WAL Sync 调用前、Sync 返回成功后、Sync 返回错误/结果不确定；
4. DB 可见性发布前后；
5. MANIFEST append 前、部分写后、Sync 前、Sync 成功后（若该阶段仍保留）；
6. segment seal 前后、generation create/publish 前后、Rotate/Reset 前后；
7. Close/StopAndSync 与后台线程失败路径。

每次恢复逐项验证 key/value/type/sequence，不能只验证 Open 返回 OK：

- 已确认 WAL durable boundary 覆盖的数据必须全部恢复；
- WAL Sync 已完成但 MANIFEST boundary 未确认的结果不确定批次，必须按现有 WAL/MANIFEST 协议恢复，不得将 API error 错误解释为未生效；
- 不能重复应用记录或造成 sequence gap；
- 已确认前缀内任意字节损坏、CRC 不匹配、MANIFEST 锚点冲突必须 fail-closed；
- 所有恢复模式（tolerate tail / absolute consistency / point-in-time / read-only）必须保持既有 v2 语义；
- read-only Open 不得截断或修改任何 WAL/目录文件。

需要区分“进程崩溃测试”“文件系统/设备故障模拟”和“真实掉电测试”；软件 fault injection 不可冒称真实掉电验证。

### 6.3 并发与生命周期

- 1/2/4/8 writers，CAS 与 legacy append 两路径；单 Put、WriteBatch(1/16/64/256 records)。
- 并发 Put/Delete、Get/Mixed、Flush/Compaction、WAL segment rollover。
- Reset 与写入准入/排空竞争；Close/Destroy 与在途 Commit；Rotate 与新旧 WAL 发布。
- leader/follower 竞争、CAS queue hole、失败 leader、sticky error、回调失败、线程异常退出。
- Linux TSan 覆盖所有新增共享状态与故障路径；并发模型测试验证 WAL ticket 与 boundary completion 对应、DB 运行期 WriteBatch 可见性不被破坏。

### 6.4 性能矩阵与计量口径

严格模式配置固定为：`sync_wal=true`、`wal_sync_interval_us=0`、`wal_bytes_per_sync=0`。所有结果必须从 benchmark 输出中再次校验配置，不能只依赖 workflow echo。

| 维度 | 取值 |
|---|---|
| Writers | 1 / 2 / 4 / 8 |
| 逻辑 batch size | 1 / 16 / 64 / 256 records |
| Workload | Put-only / mixed Put+Get / Put+Delete / sustained write |
| Commit strategy | 当前双屏障 baseline / 新 Commit 候选 |
| rounds | 至少 5 轮交错顺序；runner 资源不稳定时至少 7 轮 |
| Stats | 生产吞吐 stats disabled；独立诊断 stats enabled |
| Latency | P50/P95/P99/max，说明采样间隔及样本数 |
| CPU | user/system CPU、CPU time/op、RSS、voluntary/involuntary context switches |
| Integrity | 每轮 post-write verify、close/reopen、完整 key/value/sequence 校验 |
| Storage | 文件系统、挂载选项、runner 型号、内核、编译器、构建类型 |

必须报告中位数、离散程度（CV 或 MAD）、原始日志和每轮值。不得将不同 runner 的绝对吞吐直接做因果比较。严格模式与 10ms budgeted background 仅可作为不同语义的参考组，不得作为等价 A/B。

### 6.5 CI / 本地验证顺序

1. 低成本：格式单测、WAL recovery、MANIFEST recovery、DB write/reopen、静态检查。
2. Linux GCC Release：完整 CTest + 新增故障注入集 + 目标 benchmark。
3. Linux TSan Debug：新增并发、Reset/Rotate/Close 竞态及完整 TSan smoke。
4. 性能 A/B 单独触发，不与普通 correctness CI 重复执行；脚本设置足够 timeout，避免 5 分钟硬超时造成整组数据不完整。
5. Windows MSVC：合并前一次性 clean configure/build/CTest，核验 POSIX/Windows 文件同步和原子替换语义。
6. 若 CI 失败，先读取 job 完整日志，分类代码/测试/脚本/环境问题，再集中修复；不得逐个小问题碎片化提交。

## 7. 性能验收标准

- 正确性与严格持久化承诺是先决条件，任何性能提升不能抵消 P0 数据安全失败。
- 必须与同一 runner、同一 workload、同一输入规模、同一编译配置下的双屏障 baseline 对照。
- 单 Put（batch=1）和 WriteBatch(16/64/256) 分开报告，不能用大 batch 提升掩盖单 Put 回归。
- 至少报告 1/2/4/8 writers 的吞吐与 P95/P99；不能只看 ops/s。
- 默认不减少 WAL Sync 与 MANIFEST boundary Sync 的数量；目标是在不改变持久化承诺的前提下，让后续 WAL group 的 Append/Sync 与前一 group 的 MANIFEST boundary commit 有序重叠。
- 单线程 strict 没有后续 group 可供重叠，不承诺改善；收益重点验证 2/4/8 writers 及持续负载。
- 若 CAS/legacy pipeline 不能同时保证 callback 单调、每 ticket 等待与 fail-closed，则不实施该路径；不得以移除 MANIFEST Sync 作为替代。
- 任何 P95/P99、CPU、上下文切换或错误率明显恶化，都要解释并给出是否接受的依据。
- 未完成掉电/故障矩阵、兼容性或 Windows 验证前，不允许将新策略设为默认。

## 8. 开发轮转方式（遵照 infra docx #49）

本分支严格按《49-development-work-rotation.md》执行：

A. **范围与基线**：固定分支/HEAD、核实 CI、读取代码/调用方/文档/工作流。  
B. **完整审查**：按正确性、并发、API、性能、测量、测试、构建、文档建立可定位问题台账，区分真实缺陷/脚本错误/测量问题。  
C. **整体批次规划**：先契约与格式，再 WAL 状态机，再 DB/VersionSet 集成，再恢复/故障注入，再并发与测量；同根因合并处理。  
D. **整体实施**：实现、所有调用方、测试、CI、文档同轮闭环；不以临时绕过、吞错、弱化断言换绿。  
E. **提交前审查**：完整 diff、调用点、锁序、资源生命周期、错误传播、格式兼容、测量口径、文档一致性。  
F. **统一提交**：一个完整工作包一次提交；只有独立回滚/风险门槛或阻断修复才拆分。  
G. **集中验证**：先低成本本地检查，再 Linux GCC/TSan；性能实验单独触发；Windows 合并前验证。  
H. **结果闭环**：每轮报告基线/HEAD、发现项、修改文件、commit、测试数量与结果、CI run/job、性能样本与原始日志、未验证风险。

每次轮转输出必须区分：**已审查、已修改、已本地验证、CI 运行中、CI 成功、CI 失败、未验证、待处理**。不得将 skipped/in_progress/timeout 说成成功。

## 9. 问题台账（初始）

| ID | 级别 | 现象/风险 | 状态 | 下一步 |
|---|---|---|---|---|
| WC-I01 | P0 | WAL Sync 后每批再执行 MANIFEST durable-boundary Sync，严格路径双屏障 | 已由代码路径与诊断确认；默认保留两屏障 | 评估跨 group pipeline，证明独立锚点与每 ticket 等待不变 |
| WC-I02 | P0 | 仅靠 WAL 内 Commit marker 无法独立证明已确认尾部未被后续截短 | 设计风险已识别 | 明确承诺与独立锚点方案；未解决前不删 MANIFEST barrier |
| WC-I03 | P1（条件项） | 若产品要求崩溃恢复 WriteBatch 原子性，需引入新 Commit 格式并兼容 v2/tag 7/8/9 | 当前优化默认不改格式 | 仅在明确批准语义扩展后启动格式设计 |
| WC-I04 | P0 | WAL Sync 与 metadata boundary completion 解耦后的 ticket/sequence 线性化关系需明确 | 已形成双水位与 descriptor 协议草案；未实现 | 按协议实现并以 deterministic barrier 验证每 ticket 完成顺序 |
| WC-I09 | P1（条件项） | CAS/direct-encode/legacy 逻辑 WriteBatch 边界（仅在 crash-recovery 原子性扩展时需要） | 条件性风险；默认 v2 pipeline 不引入 marker | 不纳入当前性能优化；若产品批准 crash-recovery batch atomicity，再独立立项 |
| WC-I10 | P1（条件项） | v2 逐条 replay 与错误返回批次的恢复行为（本专项保持既有语义） | 条件性风险；默认不改变现有恢复行为 | 只有产品批准 crash-recovery batch atomicity 时才设计新格式 |
| WC-I11 | P1（条件项） | v3 Commit marker 与 MANIFEST boundary 映射（仅在格式扩展获批时需要） | 条件性风险；当前默认不改 WAL v2 | 格式扩展获批后再覆盖 snapshot/checkpoint/VerifyIntegrity 全链路 |
| WC-I12 | P1 | 现有物理 group commit 已将多个逻辑写者合并到一次 WAL Sync + 一次 MANIFEST boundary commit | 已由代码审查确认 | 性能计划区分屏障次数、物理批次大小和每逻辑操作 CPU/编码成本 |
| WC-I13 | P0 | legacy/CAS leader 当前都在 MANIFEST callback 返回后才释放 leader/发布 waiter completion | 已由源码路径确认；descriptor/FIFO/节点引用协议已形成草案 | 实施 legacy/CAS 双路径，保留 MPSC sentinel 引用并验证 TSan |
| WC-I05 | P0 | Reset/Rotate/Close/Flush/replay-floor 与双阶段 completion pipeline 的排空/错误传播 | 生命周期/析构顺序已审查；worker drain 协议已定义，未实现 | 实施 StopAndSync drain、RetireGeneration gate、析构 join 与故障测试 |
| WC-I06 | P1 | 当前严格实验超时，无法完成完整性能矩阵 | 已调整专项矩阵为 20k/线程并保留 5 轮；未运行新矩阵 | 触发专项 marker，核对完整率与样本离散程度 |
| WC-I07 | P1 | WriteBatch 实验脚本管道语法错误 | workflow 已改为重定向输出后 cat；未执行专项 CI | 触发专项 marker，核对 54 组样本及恢复校验 |
| WC-I08 | P1 | 性能结果需保留 CPU/RSS/context switch 和完整原始样本 | 方案已定义 | 新 workflow 实施 |
| WC-I14 | P0 | WriteBatch strict/background benchmark 参数此前未生效，两组实际都走 10ms background | bench_wb CLI 已增加 interval/bytes 参数，workflow 已改为显式传参；#1651 验证中 | 核验每组日志中的 sync_policy/interval/bytes，并确认 54 组完整结束 |

## 10. 完成定义（Definition of Done）

- [ ] 严格持久化语义及故障模型形成明确、经审查的协议。
- [ ] WAL Commit 格式/状态机完成；旧 WAL v2、旧 MANIFEST 兼容测试通过。
- [ ] 所有写入入口及 DB/VersionSet/Reset/Rotate/Close/Flush 调用链完成接线。
- [ ] 新增格式、恢复、故障注入、并发、TSan 测试全部通过。
- [ ] 已确认 Commit 在进程崩溃/系统崩溃恢复中不丢失、不重复、不乱序。
- [ ] 当前承诺范围内的已确认数据损坏/截短检测能力未被静默削弱。
- [ ] Linux GCC 与 TSan 成功；Windows 合并前成功。
- [ ] 严格模式性能 A/B 有足够轮次、完整原始日志和 CPU/延迟/正确性数据。
- [ ] 文档、代码注释、配置说明、CI 和格式兼容矩阵一致。
- [ ] 提交前按 docx #49 完成整体自审，并在交付报告中列出所有未验证事项。

---

**当前状态声明**：本文件只定义优化范围、协议风险、实施顺序和测试门槛。尚未修改生产 WAL/DB/VersionSet 代码；尚未新增 Commit record；尚未改变默认配置或持久化语义。

---

## 11. 历史重构复盘与本方案修订（2026-12-23）

> 本节是对历史设计记录的证据复核，不把历史文档中的“已完成/最优/正确”直接视为当前事实。历史性能数字只描述其对应提交、平台、配置和负载；当前实现以本专项分支代码为准。若历史结论与当前源码、测试或更新后的负载不一致，以可复现的当前证据重新裁决。

### 11.1 本次复核范围与证据等级

本次核对了以下仓库材料，并抽查了当前专项分支的对应源码：

- `docs/读写路径分析与重构经验总结.md`（原始评估 2026-12-09，审订 2026-12-13）：写路径 pipeline/CAS、MPSC 生命周期、失败方案、资源成本和历史 A/B 结论。
- `doc/08-WAL连续Leader优化实施与10轮AB稳定性验证.md`：连续 leader 的动机、实现边界和 10 轮历史 A/B。
- `doc/09-重构项完成状态检查与剩余项分析.md`：区分已实施、未实施、测量后否决和已回滚项目。
- `doc/10-重构完成报告-WAL锁外编码与mmap与MultiGet.md`：两阶段写入试验的回滚原因。
- `docs/sync-wal分支分析与修正.md`：严格/预算同步分离、WAL 分段、聚批窗口和锁序。
- `docs/WAL代际元数据与Reset事务化协议.md`：MANIFEST generation/durable-boundary 的引入动机、状态机、Reset 故障矩阵及兼容边界。
- 当前专项分支 `6d2fccd376974c668f4dfb53fe17a23df4d0e8e0` 及 `include/lsm/wal.h`、`include/lsm/options.h`、`src/wal.cpp` 的对应实现。

证据等级：
1. **当前源码可核对**：可以作为当前设计约束，但仍需通过新增测试验证新 worker 的交互。
2. **历史测试/基准记录**：只作为风险线索和实验假设，不能当作当前性能验收数据。
3. **历史文档中的结论性描述**：必须由当前源码与当前 workload 重新验证；文档文字本身不是证明。
4. **本次尚未完成的事项**：不能以本节复盘代替完整锁序、调用链和生命周期审查。

### 11.2 历史经验：应继承的设计原则

| 历史经验 | 当时观察到的问题/证据 | 对本专项的约束 |
|---|---|---|
| WAL 数据 Sync 不应简单迁移到普通后台线程 | 早期 pipeline 后台刷盘历史记录为单线程写吞吐约 -78%、读约 -25%、延迟抖动约 10 倍；虽然预算模式曾有收益，但严格同步路径不能照搬 | **Stage 1 继续由有序 WAL leader 执行 Append/Sync**。本方案的后台 worker 只负责已完成 WAL Sync 之后的 MANIFEST 元数据提交，不接管 WAL Sync，不改变 strict 返回语义 |
| 锁外编码、短临界区有效，但额外阶段未必有效 | WAL 锁外编码历史 A/B 有收益；另一轮 Enqueue/WaitFlushed 两阶段写入实验，因两次 mutex 获取成本高于实际重叠收益，写吞吐约 -6%、p99 约 +4%，DB 层调用最终回滚 | descriptor 传递应是轻量、不可变、单次所有权转移；避免在热路径增加重复锁、重复拷贝、重复状态查询。worker 设计必须证明确有跨组重叠或 MANIFEST Sync 摊销 |
| 聚批必须是自适应的，不能把等待者封死 | 固定睡满 200µs 会让稀疏 leader 白付完整窗口；后续改为约 1µs 片轮询、连续约 2µs 无新增即提前结束。放宽 `MaybeGather` 到 `sync_wal=false` 曾造成读吞吐从约 800k 降到 8066 ops/s、p99 从约 22µs 升至约 3700µs，随后回滚 | metadata worker **只做 opportunistic drain**：队列已有 ready descriptor 就立即取连续前缀；不得为凑 batch 设置固定等待窗口，不得在释放队列锁期间设置会阻止 WAL leader/follower 前进的 gathering 状态 |
| “连续 leader”收益来自消除交接，不代表可以无条件扩展 leader 工作 | 历史 10 轮测试中读 p99 中位改善约 36.7%、读吞吐约 +23.2%，写吞吐约 +3.8%；测试配置是 Windows、sync_wal=false，不是当前 strict workload | 保留当前 leader/follower 的公平交接和唤醒约束；不把历史读写收益外推到 strict 路径，也不让 metadata worker 回头控制 WAL leader |
| 失败必须推进/终结水位，不能制造永久空洞 | 历史 CAS 失败批不推进水位会导致永久等待；编码异常需 abandon 占位并设置 sticky error；节点释放曾导致 MPSC dummy UAF | descriptor 队列必须有明确 ticket 范围、入队序号、完成/失败状态及引用所有权；失败时终结本组和后继 waiter，不得留下永远等待的 FIFO 空洞 |
| 生命周期准入和排空是协议的一部分 | Reset 历史修复发现，仅统计已登记 writer 不足以保护等待准入的调用者；现有原子 admission gate 关闭准入并等待计数归零；StopAndSync 要执行最终同步 | 新 worker 必须纳入 RetireGeneration/Reset/Rotate/Close 的准入关闭和排空顺序；不得只 drain 队列长度而忽略“已准入但尚未入队”的 writer |
| “就绪即提交”优于等待整批最慢任务 | flush 批收尾实验因首个完成者等待整批构建结束，增加背压释放延迟；改为 worker 完成后立即 SyncAndClose，吞吐持平且慢态减少 | metadata worker 不等待尚未 WAL-synced 的 descriptor；只合并已经 ready 的连续 FIFO 前缀。任何等待都必须有上限或由真实工作完成事件驱动 |
| 微基准机制收益不等于端到端收益 | 历史 MANIFEST LogAndApplyBatch 小程序显示 n 次 fsync 合并为一次可摊薄约 3–15 倍且 37/37 测试通过，但 bench_mt 端到端无收益（batch=8 约 -2.2%），最终回退 | Metadata Group Commit 是**有条件的候选优化，不是已证明的收益**。必须在当前 strict WAL Commit 负载下同时验证 MANIFEST Sync 次数、单/多线程吞吐、P95/P99、CPU/内存和错误恢复；若仅减少局部 Sync 却不改善端到端目标或明显损害尾延迟，则不启用 |
| 并发原语复杂度不能以“lock-free”标签替代测量 | 128-bit CAS 特化的历史记录显示裸竞争吞吐未必优于轻量锁；主要价值是确定性与减少 libatomic 依赖 | 不重写现有 CAS/MPSC，不因新 worker 引入另一套无锁队列；先使用有界 FIFO + 清晰互斥/条件变量协议，测量证明锁成为瓶颈后再单独评估 |
| 性能必须同时核算资源与慢态 | 大 memtable、后台并行 flush/compaction、超订阅等历史实验出现吞吐收益被内存、CPU 抢占或慢态抵消 | 除吞吐外必须报告 P50/P95/P99/max、CPU/op、RSS/队列峰值、上下文切换和慢态轮次；不得只报告 MANIFEST Sync 摊薄倍率 |

### 11.3 历史结论中需要纠正或重新核验的内容

1. **历史数字不具备跨版本可比性。** `docs/读写路径分析与重构经验总结.md` 已明确 12 月 9 日之前的数据属于历史代码形态；连续 leader A/B 又是 Windows `sync_wal=false`。这些数字不能作为本专项 strict WAL/Manifest 的基线、收益预测或验收门槛。
2. **MANIFEST 批提交的历史回滚不能直接否定当前方案，也不能被忽略。** 旧实验针对 compaction/flush 的 Edit 提交频率，提交段只占相关路径约 10–20%；当前 strict 写路径每个物理 WAL Sync 之后都需要 durable-boundary callback，瓶颈结构不同。因此旧实验只能说明“局部 fsync 摊薄不必然改善端到端吞吐”，本方案必须在 strict Put/WriteBatch 中重新验证。
3. **当前注释存在等待策略陈旧/冲突，必须在实现前澄清。** 当前 `include/lsm/wal.h` 注释称原 `spin_ns>0` 路径已删除、等待已收敛到 condition_variable；但 `include/lsm/options.h` 仍保留 `wal_spin_ns=12000` 及“默认 spin 路径”的旧说明，`src/wal.cpp` 又同时包含 CV leader/follower 注释和 CpuRelax 相关逻辑。不能仅凭某一处注释判断实际等待策略。实施前需逐个构造配置和调用路径，确认字段是否已废弃、环境变量是否仍生效、哪些 CpuRelax 属于 CAS completion 而非 leader 等待，并统一注释/配置/测试；除非该核验证明与本专项直接相关，否则不顺手重构等待策略。
4. **历史“MANIFEST 每 Edit 即 Sync”不等于当前每个逻辑写入各自 Sync。** 当前物理 WAL group commit 已可把多个逻辑写者合并到一个 WAL Sync 和一个 boundary callback。所有新测量必须分别统计逻辑写入数、物理 WAL group 数、descriptor 数、MANIFEST edit 数和 MANIFEST Sync 数，不能把逻辑批次直接当作屏障次数。
5. **历史 Reset/代际文档存在阶段性覆盖。** 早期章节中的“尚未实现”状态被后续 10.7/10.8 更新覆盖；本专项应以当前代码和对应 HEAD 的测试为准，尤其不能把旧阶段状态误报为当前缺陷，也不能把早期 CI PASS 外推到后续提交。

### 11.4 对当前目标架构的修订：三级提交流水线

历史复盘支持“分离 WAL 持久化与元数据提交”，但不支持把 WAL Sync 移交后台线程，也不支持无条件等待更多请求。目标架构修订为：

**Stage 1 — 有序 WAL 写入与 Sync（保留现有 leader 模型）**
- CAS 与 legacy 两条入口继续共用既有严格语义。
- 由当前有序 leader 完成 Append/Sync；不将 WAL Sync 移到新后台线程。
- 每个物理 group 完成 Sync 后，产生不可变 completion descriptor，至少包含 ticket 范围、generation、segment、durable_size、last_sequence 和 Sync 结果。
- 发布独立的 `wal_synced_ticket/sequence` 水位；此水位只表示 WAL 文件 Sync 已成功，不代表严格提交已经完成。

**Stage 2 — 有界、FIFO 的 MANIFEST Metadata Commit**
- 新增有界 descriptor FIFO 和独立 metadata worker；worker 只消费 Stage 1 已完成 WAL Sync 的连续前缀。
- worker 被唤醒后立即 drain 当前 ready 前缀，不使用固定时间窗口，不等待未来 WAL group 到达。
- **Metadata Group Commit 采用“先保守、后合并”的规则：**
  - 初始正确性实现允许一个 descriptor 对应一个 MANIFEST edit/Sync，以先验证流水线和生命周期。
  - 在确认 VersionEdit 多 boundary 的排序与恢复语义后，再允许一次 Edit 携带多个已 ready boundary。
  - 同 generation、同 segment 的连续 boundary 只有在后一个 boundary 严格覆盖前一个字节前缀、sequence 单调且不跨越未完成 descriptor 时，才可在 edit 中折叠为该段最新边界；所有被折叠 descriptor 的 waiter 仍必须保留并在同一次 MANIFEST Sync 成功后完成。
  - 不同 segment/generation 可否放入同一 VersionEdit，必须由 VersionSet 当前状态机和恢复顺序证明；第一版默认不跨 generation 合并。跨 segment 合并仅在连续发布、全局 sequence 单调、每个 boundary 独立校验及 snapshot replay 均有确定性测试后开放。
- MANIFEST Append/Sync 成功后，才发布 `boundary_committed_ticket/sequence` 水位。
- MANIFEST 失败或结果不确定时，当前 edit 覆盖的所有 descriptor 及其后继均 fail-closed；sticky error 阻止任何后续成功确认。WAL 已 Sync 而 boundary 未提交的批次继续按“不确定结果”处理。

**Stage 3 — DB 完成与可见性发布**
- DB 按 ticket/sequence 对应 descriptor waiter；只有对应 durable boundary 已提交且 DB 原有应用/完成条件满足后，才能向严格模式调用者返回成功。
- `visible_sequence` 是独立水位，不得直接跟随 WAL Sync 水位或 MANIFEST boundary 水位推进；继续遵守当前 DB 的批次应用和连续完成规则。
- Stage 1、Stage 2、Stage 3 均不得越过各自顺序；错误不得跳过前序失败项。

### 11.5 新增的历史风险门禁与实施顺序

| ID | 优先级 | 历史教训对应的风险 | 新门禁/动作 |
|---|---|---|---|
| WC-H01 | P0 | 后台 WAL Sync 曾造成单线程/读路径严重回归 | 明确禁止把 WAL Append/Sync 移入 metadata worker；worker 只提交 MANIFEST |
| WC-H02 | P0 | MANIFEST 批提交历史上有局部收益、端到端无收益并回滚 | Metadata Group Commit 必须独立 A/B；未证实端到端收益不得默认启用 |
| WC-H03 | P0 | 新的两阶段写路径曾因额外锁/队列开销而负收益 | descriptor 结构轻量化；核算每次写入额外锁获取、分配、拷贝、唤醒与 CPU/op |
| WC-H04 | P0 | 固定聚批窗口及锁外 sleep 曾使 follower 全面阻塞 | worker 只 opportunistic drain；不得为凑 batch 固定 sleep 或阻塞 WAL leader |
| WC-H05 | P0 | CAS 空洞、abandon、节点 UAF、Reset admission 竞态曾导致卡死/数据风险 | 保留现有 MPSC 节点引用/abandon/sticky error/admission gate；对 descriptor 引用与 FIFO head/tail 建立同等明确的所有权证明 |
| WC-H06 | P0 | Reset/Rotate/Close 的 writer admission 与 final sync 是持久化协议的一部分 | worker drain/join 必须发生在 VersionSet/WAL owner 析构之前；StopAndSync/RetireGeneration 的最终 boundary 必须等待 worker 完成 |
| WC-H07 | P1 | 旧等待配置注释互相冲突 | 实施前核实 `wal_spin_ns` 实际生效范围并修正文档；不把旧注释当作代码事实 |
| WC-H08 | P1 | 头文件增量编译曾混用模板实例导致 ODR 问题 | 修改公共头文件后使用干净 build 目录完成全目标重编，不能只重编 lsm 库 |

建议实施分成两个可审查门槛，但仍按集中批次完成：
1. **正确性先行门槛**：实现 Stage 1→Stage 2 有界 FIFO、worker、每 descriptor 独立 boundary 提交、watermark、错误传播和全生命周期 drain；先不做 boundary 折叠。
2. **Metadata Group Commit 门槛**：在第一阶段正确性通过后，启用 ready-prefix 多 boundary edit/安全折叠，并补充同段、跨段、跨代际的独立证明和 A/B。若批处理收益不足，可保留流水线但关闭合并，不得为了追求架构完整而强行启用。

### 11.6 修订后的性能验收与回退标准

保留原第 6 节的 strict 配置、恢复校验和 Linux/TSan/Windows 平台策略，并增加：

- A：当前 strict 基线（现有物理 WAL group + 每 group boundary commit）。
- B：仅 Stage 1/2 流水化、每 descriptor 独立 MANIFEST commit。
- C：仅 Metadata Group Commit（不做 WAL/metadata 阶段重叠）。
- D：流水化 + Metadata Group Commit。
- 四组必须保持相同 WAL Sync、MANIFEST durable boundary 和 API 成功返回语义；预算后台模式只作为非等价参考，不参与 strict 优胜判断。
- 单线程 Put 是强制门槛：因为没有后续 group 可重叠，不能期待 pipeline 自身带来吞吐提升；额外队列/线程/唤醒开销若导致显著退化，应优化或关闭该路径。
- 1/2/4/8 writers 分别统计逻辑 Put/WriteBatch 数、物理 WAL group 数、descriptor 数、MANIFEST edit 数、MANIFEST Sync 数。报告 `MANIFEST Sync / successful logical writes` 与 `MANIFEST Sync / physical WAL groups`，不得混淆分母。
- 至少 5 轮交错测试，保留逐轮原始数据；同时报告 P50/P95/P99/max、吞吐、CPU/op、RSS、队列峰值、上下文切换、descriptor 合并比例及 MANIFEST Sync 摊薄比例。
- Metadata Group Commit 若降低 Sync 数但没有端到端吞吐/尾延迟收益，或增加明显的 CPU、内存、排队延迟，则不启用合并；不得用微基准的 fsync 摊薄倍率代替端到端验收。
- pipeline 若导致单线程明显退化、P99 放大、队列积压无法有界收敛或 worker 退出无法确定完成状态，应回退到当前同步 boundary callback；不能牺牲正确性换性能。

### 11.7 本次复盘状态

- 已完成：历史文档与当前专项分支关键源码的定向交叉核对；识别出历史方案中可复用的原则、明确失败/回滚经验，以及当前等待配置注释冲突。
- 已纳入设计：三级流水线、metadata worker 责任边界、先独立提交后启用聚合的两阶段门槛、历史回滚教训、额外测试和 A/B 指标。
- 已完成定向代码级审查（见第 12 节）；descriptor 所有权/异步完成协议、worker shutdown 的实现证明、VersionEdit 多 boundary 的组合测试仍是实施前门禁，尚未由代码或测试证明。
- 本次变更只更新设计计划，不修改生产代码，不触发编译、测试或性能 CI。


---

## 12. WAL 严格提交路径完整代码审查（2026-12-23）

> 审查对象：当前专项分支 `correctness/wal-commit-strict-durability-optimization-20261223` 的 WAL 写入、durable-boundary 回调、DB 写入完成、VersionSet/MANIFEST 状态机、恢复及代际轮转相关代码。此处“完整审查”指对本专项直接影响的调用链、锁序、错误传播、状态转换和生命周期进行了定向静态审查；不等于已通过新实现的运行时验证，也不代替故障注入/TSan。

### 12.1 当前真实调用链（代码核对）

**严格前台写入：**

1. `DB::WriteInternalT` 先为 sequence completion 预约容量，再调用 `WAL::Append/AppendBatch`。
2. Legacy/ticket 路径和 CAS leader 路径各自形成物理组；在 `io_mu_` 下顺序 Append，并在要求严格 Sync 时调用 WAL 文件 `Sync()`。
3. 文件 Sync 成功后捕获精确的 `(generation, segment, durable_size, last_sequence)`，释放 `io_mu_` 后调用 `CommitDurableBoundary`。Legacy/FlushBatch 路径在 leader 的 `FlushBatch` 返回前执行该回调；CAS 路径在发布该批完成状态前执行回调。
4. DB 回调 `CommitWalDurableBoundary` 获取 `wal_metadata_mu_`，验证 generation/segment 已发布、未 obsolete，以及同段 durable_size/last_sequence 同步前进；再构造一个 `VersionEdit` 调用 `VersionSet::LogAndApply`。
5. `VersionSet::LogAndApplyLocked` 先复制并校验候选 WAL metadata 状态、准备候选 Version，再执行 MANIFEST Append + Sync。Append/Sync 失败会把 `commit_state_uncertain_` 置为 true，拒绝后续追加。
6. 只有上述 callback 成功，WAL 组提交才向 DB 返回成功；DB 随后应用 MemTable，调用 `CompleteSequenceRange` 推进连续完成水位，最后才向调用者返回。

**结论：**当前严格写入成功确认包含 WAL 文件 Sync、MANIFEST durable-boundary Append+Sync、MemTable 应用及连续完成发布。Stage 1 的 WAL Sync 成功不是 API 成功点，MANIFEST durable boundary 也不能被降级成后台 best-effort。

**预算模式：**
- 非显式 Sync 的写入允许在 Flush 到 OS 后返回；后台 `SyncLoop/SyncFileInPlace/SealActiveSegment` 负责 WAL Sync 和 durable-boundary 回调，失败写入 WAL sticky error，由 `StopAndSync` 汇总。
- 预算模式下显式 `WriteOptions.sync` 仍在返回前执行 WAL Sync 和 boundary callback。
- 新 worker 必须区分“后台预算持久化事件”和“有严格调用者等待的显式/全局 Sync descriptor”，不能让后台预算语义污染 strict 的完成口径。

### 12.2 确认的架构门禁（P0）

| ID | 发现/约束 | 代码依据 | 对新架构的强制要求 |
|---|---|---|---|
| AUD-P0-01 | 当前 WAL callback 是同步返回值契约；WAL leader 在 callback 完成前不能结束当前物理组 | `WAL::FlushBatch`、CAS leader 的 `DrainCas`、`CommitDurableBoundary`；`DB::WriteInternalT` 在 Append 成功后才应用 MemTable | 不能只把 DB callback 改为 enqueue 后立即返回。必须把“WAL 已 Sync”与“boundary 已提交”拆成两个完成阶段，同时保留每个物理组的 completion token；Append 调用者仍须等待自己的 boundary token 后才可应用 MemTable/返回成功 |
| AUD-P0-02 | 单一 `boundary_committed_ticket/sequence` 标量不足以表达完成状态 | 现有回调在释放 `io_mu_` 后执行；多个线程可能先后完成文件 Sync、却以不同顺序进入 metadata callback；case53 已确定性证明 segment 1 callback 可先于 segment 0 | 每个物理组必须有独立 completion 状态/结果；允许 callback 完成乱序。若另设连续水位，只能表示连续完成前缀，不能拿最大已完成 sequence 冒充连续水位 |
| AUD-P0-03 | descriptor 到达队列的顺序不等于 WAL Sync/sequence 顺序 | `SealActiveSegment`、`FlushBatch`、`SyncFileInPlace` 都在释放 `io_mu_` 后执行 callback；case53（真实 WAL callback）已覆盖跨 segment 后段先提交 | FIFO 只能定义 worker 的消费顺序，不能假设 enqueue 顺序就是 WAL 顺序。descriptor 至少需要 generation/segment/durable_size/last_sequence 和独立 waiter；同段旧边界迟到时应识别为被新边界覆盖，而不是写入 MANIFEST 或错误地破坏状态 |
| AUD-P0-04 | 异步 MANIFEST 失败必须恢复当前同步 callback 的 fail-closed 强度 | 当前 callback 失败被写入 WAL `last_error_`；DB 写路径冻结；MANIFEST Append/Sync 失败将 VersionSet commit state 标记 uncertain | worker 必须先发布 generation 级 sticky failure/关闭后续准入，再唤醒所有受影响 waiter；一个 Edit 覆盖的全部 descriptor 均返回失败/结果不确定；不得在失败通知之后继续确认后继 WAL 组 |
| AUD-P0-05 | WAL 代际退役依赖 StopAndSync 对最终 boundary 的同步完成保证 | `RetireGeneration` 关 writer admission、等待队列/leader/CAS writer 排空，再调用 `StopAndSync` 并校验 replacement；`FinalSync` 还会触发最后一次 boundary callback | 新 worker 必须提供按 generation 的 drain/fence：旧 WAL 的最后一个 descriptor 经 MANIFEST Sync 完成或失败后，`RetireGeneration` 才能返回；不能仅等待 WAL SyncLoop join，也不能只检查 descriptor queue 当时为空 |
| AUD-P0-06 | worker 生命周期必须覆盖 WAL 最终回调，又必须先于 VersionSet 析构 | `DB::Impl` 当前成员顺序为 `versions_` 后接 `wal_`，反向析构使 WAL 先析构；WAL callback 捕获 DB Impl 并访问 VersionSet | 若 worker 放入 Impl，声明顺序必须保证 WAL 析构/FinalSync 时 worker 仍可接收任务，而 worker drain/join 后 VersionSet 才析构。DB 析构体不能在 WAL 最终 Sync 前提前停止 worker |
| AUD-P0-07 | 锁序不能引入 metadata→memtable 反向依赖 | 现有 flush 提交锁序是 `memtable_mu_ -> wal_metadata_mu_ -> VersionSet::mu_`；boundary callback 只取 `wal_metadata_mu_` 后调用 VersionSet；RotateMemtable 在写路径独占区内排空旧 WAL | worker 取队列锁后必须先释放队列锁，再获取 `wal_metadata_mu_`；禁止持有队列锁等待 MANIFEST I/O；worker 不得获取 `memtable_mu_` 或 WAL `mu_/io_mu_`；任何队列满等待都不得持有 WAL I/O 锁 |
| AUD-P0-08 | descriptor 资源必须有界且失败可见 | DB 已在 WAL 调用前预约 `completion_slots_inflight_`，以防 WAL 成功后 completion vector 分配失败；CAS/MPSC 历史上存在空洞、abandon、节点 UAF 风险 | 新 descriptor 应采用同类“提交前预约/预留槽”协议；若资源预留失败，必须在 WAL Sync 前阻止该组进入不可逆阶段，或在 Sync 后立即设置 sticky error 并将该组作为不确定结果处理。不得静默丢弃已 Sync descriptor |
| AUD-P0-09 | Segment 发布与 durable boundary 是两个不同的持久化门槛 | `PrepareNextSegment` 先创建并 Sync 段文件、SyncDir，再通过 `CommitWalSegmentRange` 提交 MANIFEST high-water，之后才把段交给写者 | 不得把 segment high-water 发布合并成可延迟的普通 boundary batch；新 segment 在 kPublishSegment 的 MANIFEST Sync 成功前不能对写者可见 |
| AUD-P0-10 | 轮转/Flush 的 replay-floor 编辑必须与 boundary commit 串行 | `FlushImmutable` 路径在 `memtable_mu_` 下获取 `wal_metadata_mu_`，同一 VersionEdit 推进 SST/last_sequence/log_number 并标记 obsolete generation | metadata worker 必须继续使用同一 `wal_metadata_mu_` 串行化，确保 boundary 不会在旧 generation 已 obsolete 或 replay floor 已越过后再提交；不得独立绕过 DB 回调直接操作 VersionSet |

### 12.3 VersionEdit 多 boundary 能力审查

当前代码具备实现 Metadata Group Commit 的必要基础，但这不等于任意聚合顺序都安全：

- `VersionEdit::WalDurableBoundaries()` 是 vector，可在一个 edit 中编码多个 boundary。
- `ApplyWalMetadataEdits` 先应用 generation transitions，再逐个应用 boundary；之后按 `(generation, segment)` 有序状态检查全局 last_sequence 严格递增。
- 同一 segment 在同一 edit 中出现多个 boundary 时，事件必须按 durable_size/last_sequence 递增；否则第二个较旧事件会被拒绝。因此 worker 应在构造 edit 前按 `(generation, segment)` coalesce 到最新有效 boundary，并保留所有被覆盖 waiter。
- 跨 segment/generation 的多个 boundary 只有在对应 segment 已发布、每段的 durable_size/last_sequence 配对前进、最终全局序列严格递增时才可同 edit 提交。VersionSet 的最终状态检查可以拒绝不合法组合，但不能代替 worker 正确保留 waiter 和错误归属。
- 当前 DB callback 会在 MANIFEST 写入前识别同段迟到旧边界并按已被覆盖处理；VersionSet 状态机则只接受精确重复或严格前进。worker 必须复用同一“相等/被覆盖/非法单侧推进”判定，不能把 stale descriptor 原样塞进 VersionEdit。
- `LogAndApplyLocked` 的 Append+Sync 是单一 MANIFEST commit point；失败时 commit state uncertain。一个多 boundary edit 中所有 descriptor 共享同一个提交结果，不能部分完成、部分报告成功。
- metadata-only `LogAndApplyLocked` 当前仍会复制候选 Version 和 WAL generation map，再 Append+Sync；合并 boundary 能减少这些重复复制/分配与 MANIFEST Sync，但也可能增加队列等待和单次 Edit 构建成本，必须实测。

**本轮未找到足以证明以下行为的专项测试：**一个 VersionEdit 同时含多个 generation/segment boundary；同一 segment 多个 boundary 折叠并完成多个 waiter；同段 callback 乱序；metadata batch 的 Append/Sync 失败覆盖全部 waiter。实现前必须补齐这些确定性测试。现有 case45/case53 证明跨 segment callback 可乱序，不能代替以上批处理测试。

### 12.4 生命周期和锁序审查结果

| 路径 | 当前协议 | 新 worker 必须增加的动作 |
|---|---|---|
| strict Put/WriteBatch | WAL Append/Sync → boundary callback → MemTable apply → CompleteSequenceRange | leader 先释放 WAL group 以允许下一组推进；每个调用者等待自己 group 的 boundary completion 后，才继续 MemTable apply |
| CAS leader | MPSC drain/Append/Sync → callback → 完成节点并发布 CAS flushed sequence | 将 WAL-synced 与 boundary-completed 分开；保留节点 ref/abandon/回收顺序，不能因异步 callback 提前回收仍被 waiter 引用的节点 |
| budget SyncLoop | 后台 Sync/Seal → callback → sticky error | 后台 descriptor 也走 worker，但不应伪造前台 waiter；StopAndSync 必须等待其最终 descriptor |
| SealActiveSegment | 在 `mu_ + io_mu_` 下切换 file_，锁外对 sealed 文件 Sync，再 callback | descriptor 应在捕获稳定三元组后拥有独立生命周期；worker 不持 sealed 文件句柄，也不负责 WAL 文件 Sync |
| RetireGeneration | 关 admission → 排空 writer/leader → StopAndSync → 校验 replacement | 等待旧 generation 的 worker fence；失败不替换 WAL，不提交旧 generation obsolete |
| DB 析构 | join DB bg/scheduler，尽力 Flush/Compact；成员析构时 WAL 先于 VersionSet | 最终 WAL Sync 仍可 enqueue；随后 drain worker 并记录结果；worker 不得先于 WAL 停止，也不得晚于 VersionSet |
| Flush/replay-floor | `memtable_mu_ -> wal_metadata_mu_ -> VersionSet`，一次 Edit 同步推进 SST/replay floor/obsolete | worker 不能反向获取 memtable；提交时仍由 `wal_metadata_mu_` 串行化 |
| Segment prebuild | 文件 Sync + SyncDir + MANIFEST high-water commit 后发布 | 保持同步发布，不能排入可延迟 boundary FIFO |

### 12.5 性能与测量审查

1. **单线程严格写入没有 pipeline 重叠收益。** 这是必须的负担测试；额外 descriptor、通知、worker 和 completion token 开销必须可量化。
2. **Metadata Group Commit 可能减少的不只是 MANIFEST Sync。** 每次 metadata-only `LogAndApply` 当前还复制候选 Version/WAL metadata；需要分别测量候选状态构建、Edit 编码、Append、Sync 和发布成本。
3. **descriptor 队列必须同时按数量和字节有界。** 单个 descriptor 很小，但 waiter/token、完成状态、异常消息和多个未完成 generation 会增加实际内存；只限制 descriptor 数不足以证明上界。
4. **队列等待和 MANIFEST I/O 等待不能记入 WAL Sync。** WAL Append/Sync、metadata queue wait、MANIFEST Append/Sync、boundary waiter、DB MemTable apply/CompleteSequenceRange 必须分开统计。
5. 现有 `metadata_commit` / `durable_boundary` 计时可作为起点，但还需明确 MANIFEST Append/Sync 次数、单 Edit boundary 数、coalesce 数、queue depth/bytes peak、worker backlog、waiter 数、每组完成延迟及失败计数。
6. `include/lsm/wal.h` 已将 `Tuning::spin_ns` 标为废弃；但 `include/lsm/options.h` 仍将 `wal_spin_ns=12000` 描述为“先自旋再 park”的有效等待策略。当前属于配置注释/口径不一致，实施前应核对真实读取点并同步文档；不把此问题扩展为本专项的等待算法重构。

### 12.6 必须补充的确定性测试

| ID | 场景 | 必须断言 |
|---|---|---|
| AUD-T01 | 暂停 metadata worker，strict group N 已 WAL Sync，group N+1 继续 Append/Sync | N/N+1 均未提前向调用者返回成功；WAL leader 不被 N 的 MANIFEST 等待占住 |
| AUD-T02 | 同段较新 boundary 先到、较旧 boundary 后到 | 旧 descriptor 被新 boundary 覆盖；两组 waiter 都只在覆盖它的 MANIFEST Sync 成功后完成 |
| AUD-T03 | 复用 case53 的跨段乱序 callback | 不按 enqueue FIFO 错误拒绝；恢复后段序列与 durable size 一致 |
| AUD-T04 | 多 descriptor 同段 coalesce 为一个 VersionEdit | Edit 只含该段最新 boundary；所有被折叠 waiter 在同一次 MANIFEST Sync 后成功 |
| AUD-T05 | 一个 Edit 同时含多个 segment/generation boundary | 验证发布前置条件、最终全局 sequence 单调、重开恢复一致；首版可先限制为同 generation |
| AUD-T06 | MANIFEST Append 失败、MANIFEST Sync 失败（结果不确定） | edit 覆盖的所有 waiter 均失败/unknown；DB/WAL sticky failure 生效；后续不再确认写入；重开按权威 MANIFEST/WAL 恢复 |
| AUD-T07 | descriptor 槽预留失败/队列满/分配失败 | 不丢 descriptor、不留永久 waiter；失败发生在 WAL Sync 前，或明确冻结并报告不确定结果 |
| AUD-T08 | Reset/Rotate/RetireGeneration 与 worker backlog 并发 | admission 关闭后不再有旧代际新 descriptor；最终 Sync descriptor 被 drain；旧 generation 不提前 obsolete |
| AUD-T09 | DB Close/析构时 worker 有排队任务 | WAL FinalSync callback 可完成 enqueue；worker drain/join 后 VersionSet 才析构；无 UAF/丢任务 |
| AUD-T10 | worker 运行中触发 WAL/DB sticky error | 所有已入队和等待中的组均被唤醒；无后继成功确认、无死锁 |
| AUD-T11 | 只读恢复、crash/reopen、WAL v2/legacy | 不改变只读零写入、不改变 WAL v2 编码；已确认记录完整，未确认组结果允许 unknown 但不能静默隐藏已确认前缀 |
| AUD-T12 | metadata queue 高负载与长 MANIFEST Sync | queue 数量/字节有界；背压可恢复；单线程、P99、RSS 与 CPU/op 满足回退门槛 |

### 12.7 审查结论与实施裁决

**当前可以保留的部分**
- 现有 WAL Append/Sync leader、CAS MPSC、segment prebuild、MANIFEST generation/high-water 和 durable-boundary 状态机。
- `VersionEdit` 多 boundary 表达能力。
- DB 的 completion slot 与连续 sequence range 发布机制。
- `wal_metadata_mu_` 对 boundary、Flush replay-floor/obsolete 提交的串行化。

**当前不能直接按原计划编码的部分**
- 不能把 `durable_boundary` callback 简单改成 fire-and-forget enqueue。
- 不能用单一最大 ticket/sequence watermark 代替每物理组 completion。
- 不能把 callback 入队顺序当成 WAL 顺序。
- 不能在 MANIFEST worker 失败后仅设置 worker 自身错误而不冻结 WAL/DB 准入。
- 不能在 RetireGeneration/FinalSync/析构尚有未完成 descriptor 时替换或销毁旧 WAL。
- 不能在未完成多 boundary waiter 归属与 stale descriptor coalesce 证明前启用 Metadata Group Commit。

**建议的实现协议（本审查后修订）**
1. 先定义 `WalGroupCompletion`（每物理 WAL group 一个共享完成对象），其状态至少区分：未 Sync、WAL 已 Sync、boundary 已提交、失败/结果不确定；所有同组调用者共享该对象。
2. WAL leader 完成 Append+Sync 后捕获 descriptor，预留/提交到有界队列，发布 WAL-synced 状态并释放 leader；不等待 MANIFEST Sync 持有 leader 身份或 WAL 内部锁。
3. 每个调用者仍等待自己的 `WalGroupCompletion` 到 boundary committed，之后才从 `WAL::Append/AppendBatch` 返回成功；DB 的 MemTable apply 和 `CompleteSequenceRange` 顺序不变。
4. metadata worker 只消费已 Sync descriptor；每次提交前按 generation/segment 对当前状态做 stale/equal/advance/invalid 分类；第一阶段每 descriptor 独立 MANIFEST commit，第二阶段再合并 ready descriptor 并保留 waiter 列表。
5. worker 失败时原子设置 generation/DB sticky failure，完成当前 Edit 覆盖的所有 completion 为失败/unknown，并拒绝后续组成功；VersionSet uncertain 后不再尝试追加 MANIFEST。
6. `StopAndSync/RetireGeneration/DB close` 增加 worker fence，保证指定 generation 最后一个 descriptor 完成后才允许代际切换或析构。
7. metadata worker 只持有自己的 queue/state mutex 做短操作；释放后再拿 `wal_metadata_mu_` 和 VersionSet 锁。禁止持有 queue mutex 做文件 I/O 或等待 WAL。

**审查状态**
- 已完成：strict 前台写入、CAS/legacy leader、WAL Sync/Seal/FinalSync 回调、DB completion range、MANIFEST 状态机、恢复边界、Reset/Rotate/Close 关键生命周期与锁序的定向代码审查。
- 已确认的实施门禁：AUD-P0-01 至 AUD-P0-10。
- 尚未验证：新 completion token/queue/worker 的任何实现正确性；多 boundary Edit 组合故障矩阵；Linux TSan/压力测试；性能 A/B。
- 本次未修改生产代码、未修改测试代码、未运行编译/测试/性能测试，也未触发 CI。文档更新仅记录审查结果和实施约束。


### 12.8 追加核验：现有测试覆盖与 CAS 节点所有权（2026-12-23）

本节在 12.1—12.7 的静态审查基础上，继续核对当前分支的 `tests/test_wal_recovery.cpp`、`src/wal.cpp`、`include/lsm/wal.h` 与 `src/db.cpp`。本次是源码/测试清单核验，不代表执行了这些测试。

#### 现有测试覆盖盘点

当前 `tests/test_wal_recovery.cpp` 中可识别到 55 个测试函数。与本专项直接相关的已有覆盖包括：

- `TestWalMetadataCallbacksAndStickyFailure`：验证 metadata callback 失败进入 WAL sticky error，并阻止后续写入。
- `TestWalDurableBoundaryTracksExactSequence`：核验显式 Sync、批量写及不同写路径记录的 durable boundary 序列号。
- `TestWalSyncThenManifestBoundarySyncFailure`：覆盖 WAL Sync 成功后 MANIFEST boundary Sync 失败的恢复/错误语义。
- `TestWalBoundaryCallbacksCommitOutOfOrderDeterministically`：使用真实 WAL 路径和暂停钩子，确定性制造 segment 1 boundary 先于 segment 0 boundary 提交；这验证了 callback 乱序是现实路径，而非仅理论竞态。
- `TestTransactionalWalResetWaitsForBackgroundSegmentPreparation`、`TestTransactionalWalResetStopsOnOldFinalSyncFailure` 等：覆盖部分代际轮转、后台段准备和最终 Sync 失败情形。
- 多个 completion reservation / allocation failure 测试：覆盖 DB 连续完成区间的容量预约与部分失败处理。

但这些测试并未覆盖新 worker 的核心协议。当前仍缺少：暂停 worker 时 N/N+1 两个 strict group 的独立推进；一个较新同段 boundary 覆盖较旧 descriptor 后唤醒全部 waiter；descriptor 队列预留失败与字节/数量双重上界；worker backlog 下 Close/RetireGeneration 的 fence；一个 MANIFEST Edit 覆盖多个 descriptor 时所有 waiter 的原子结果；worker 失败时跨队列全部等待者无遗漏唤醒。原 AUD-T01—T12 仍然有效，不能因现有 55 个测试数量较多而降低门槛。

#### CAS 节点与持久化 token 必须分离

源码进一步确认 CAS 写入的 sequence 在 MPSC `TryPushReserveBatch` 入队预留时分配。CAS 节点除 payload 外，还承载 abandon 占位、写者引用和消费者引用；写者需等待节点 `done` 后才能释放自己的引用，消费者还需按队列推进/hold 规则回收节点。

因此新实现不得把 CAS 节点的 `done` 改成 MANIFEST boundary 完成，也不得让 metadata worker 保存或访问 CAS 节点指针。否则 MANIFEST 延迟会延长节点存活期，改变 MPSC 复用/回收节奏，并可能使节点池耗尽或引入复用后的悬挂引用。

正确的所有权划分是：

1. **WAL I/O 节点**只负责入队、Append/Sync、leader drain、MPSC writer/consumer 引用与节点回收；其完成点仍是 WAL I/O 阶段结束。
2. **持久化完成 token**由物理 WAL group 独立持有，携带 generation/segment/size/sequence 和最终 boundary 状态；token 不引用 CAS 节点。
3. strict 调用者在自己的 token 达到 boundary committed 后才能从 Append/AppendBatch 返回成功；CAS 节点则按现有 WAL I/O 协议及时完成并回收。
4. token/descriptor 的生命周期由 DB metadata worker 与 generation fence 管理，不能依赖 WAL 节点池、MPSC head/tail 或 CAS hold list。

#### DB 写路径约束补充

`DB::WriteInternalT` 当前在调用 WAL 前预约 `completion_slots_inflight_` 并预留 `completed_ranges_` 容量；WAL 返回成功后才应用 MemTable，并在适当的锁释放后发布连续完成水位。其 `write_mu_` 是共享锁，覆盖 WAL 调用、MemTable Apply 和轮转判断：多个普通写者可并行持有，但 checkpoint/rotation 的独占端必须等在途写者退出。

异步化时，WAL 物理 leader 可以在 WAL Sync 后交出 leader 身份并让后续 group 继续；逻辑写者仍等待自己的持久化 token，之后才执行当前的 MemTable Apply/完成水位语义。不得把“leader 已释放”误解为“逻辑写者已完成”，也不得为了提前释放 DB 共享写锁而破坏 checkpoint/rotation 的排空保证。

#### 本次状态

- 已核对：现有 WAL recovery 测试函数清单共 55 项；case53 对应的跨段 callback 乱序测试确实存在；CAS sequence 预留和节点引用/回收与 MANIFEST token 是两套不同生命周期。
- 仍未实现：completion token、独立 descriptor 队列、ManifestWorker、generation fence 和新增确定性测试。
- 本次只形成审查结论；未修改生产代码或测试代码，未运行编译、测试、TSan 或性能实验。


### 12.9 第一阶段代码接入点与对象生命周期（2026-12-23）

本节把异步 boundary 第一阶段的抽象协议映射到当前实际函数和成员布局，避免实现时只改 DB callback、遗漏 WAL leader 完成条件。

#### 12.9.1 四个 boundary 生产点

当前 `src/wal.cpp` 中 `CommitDurableBoundary` 有四个实际调用点（不含定义）：

| 生产路径 | 当前所在位置 | WAL Sync 完成后的现状 | 第一阶段需要的改动 |
|---|---|---|---|
| CAS 前台写组 | `WAL::DrainCas` | 调 callback 后才发布 `cas_flushed_seq_`、`CasNode::done` | Sync 后把独立 token/descriptor 发布到 worker；随后按现有规则发布 WAL I/O 节点完成；每个 CAS 写者在释放节点引用前后均可安全等待独立 token，但 token 不得引用节点 |
| Legacy/ticket 前台写组 | `WAL::FlushBatch` | callback 在函数返回前同步执行；`AppendInternal` leader 之后才更新 `flushed_ticket_` 并唤醒 follower | FlushBatch 返回值拆成 WAL I/O 结果与 boundary token；leader 只负责推进 I/O ticket，所有属于该物理组的逻辑写者分别等待共享 token |
| 预算后台同步 | `WAL::SyncFileInPlace` | Sync 成功后同步执行 callback，失败写入 WAL sticky error | 无前台调用者时使用无 waiter 的后台 descriptor；仍需计入 generation outstanding，错误必须 sticky，StopAndSync 等待该 descriptor 的 boundary 结果 |
| 段封口 | `WAL::SealActiveSegment` | 切换活动文件后，对独立 sealed handle Sync，再同步执行 callback | descriptor 捕获稳定的 generation/segment/size/sequence；不能在 worker 中重新读取后续变化的 `file_`、`segment_index_` 或持有 sealed handle |

`FinalSync` 通过 `SyncFileInPlace` 生产最终 descriptor；`StopAndSync` 目前 join SyncLoop 后调用 `FinalSync`。改造后必须在 `StopAndSync` 返回前等待本 generation 已提交的全部 descriptor 完成 boundary，不能只等待 SyncLoop join 或 WAL 文件 Sync。

#### 12.9.2 Legacy 与 CAS 的调用者等待拆分

- Legacy 路径目前以 `my_ticket < flushed_ticket_` 判断成功。该水位只能继续表示物理 WAL I/O 已完成，不能再同时代表 MANIFEST boundary 已完成。需要将每个物理 batch 的共享 token 关联到其票号区间；leader 发布 I/O 进度后即可交接，所有票号对应的调用者在各自返回前等待 token。
- CAS 路径目前以 `cas_flushed_seq_` 和节点 `done` 表示 leader 已处理对应节点。它们继续只表达 WAL I/O 阶段。每个写者必须持有独立 token 引用，节点仍按既有 writer/consumer ref 协议回收；不得将 MANIFEST waiter 链接到 MPSC 节点或 hold list。
- 同一物理组的多个调用者共享一个 completion token，不能为每个逻辑记录重复创建 MANIFEST descriptor；但每个调用者的 API 返回仍受该 token 约束。
- token 的成功状态只能在 MANIFEST Append+Sync 成功后发布。WAL Sync 成功而 descriptor 无法入队时，不能返回成功；必须在 WAL Sync 前完成 descriptor 槽位预约，或在不可逆 Sync 后立即 fail-closed 并向该组报告结果不确定。

#### 12.9.3 ManifestWorker 的成员声明位置

当前 `DB::Impl` 的关键成员顺序是：

`wal_metadata_mu_ -> versions_ -> wal_`

C++ 成员按声明逆序析构。若 worker 由 `DB::Impl` 拥有，正确顺序必须调整为：

`wal_metadata_mu_ -> versions_ -> manifest_worker_ -> wal_`

这样析构顺序才是：

1. `wal_` 先析构；其 `StopAndSync/FinalSync` 仍能向 worker 提交最终 descriptor。
2. `manifest_worker_` 随后 drain 并 join；worker 仍可访问尚未析构的 `versions_` 与 `wal_metadata_mu_`。
3. `versions_` 最后析构。

worker 不可声明在 `versions_` 之前（否则 worker 析构时 VersionSet 已先析构），也不可声明在 `wal_` 之后（否则 worker 先于 WAL 停止，最终 callback 会投递到已停止的 worker）。

此外，DB 显式析构体中的最终 Flush/Compact 发生在成员析构之前；worker 在此期间保持运行。只读实例不启动 worker，或必须确保其无任务且析构无文件写入。worker 的 stop/drain 不应在 `DB::~DB` 入口执行。

#### 12.9.4 第一阶段最小边界

第一阶段只做 pipeline，不做 Metadata Group Commit：

1. 一个物理 WAL group 只预留一个 descriptor slot 和一个共享 completion state；slot 的数量与字节预算在执行 WAL Sync 前预约。
2. descriptor 内容固定为 generation、segment、durable_size、last_sequence、ordinal、completion state；不保存 WAL 文件句柄、CAS 节点指针、DB 临时对象指针。
3. WAL Sync 完成后，leader 以不分配内存的方式将已预约 descriptor 发布到有界队列；发布失败属于协议错误，必须冻结该代际，不能丢弃 descriptor。
4. worker 消费时释放队列锁，再获取 `wal_metadata_mu_`，沿用现有 generation/obsolete/high-water/stale 判定并调用 VersionSet；worker 不获取 `memtable_mu_`、WAL `mu_` 或 `io_mu_`。
5. 每个 descriptor 独立执行一个 MANIFEST Edit；第一阶段不 coalesce、不跨 descriptor 合并，不把 FIFO 当作 WAL Sync 顺序。ordinal/边界比较负责识别迟到旧 descriptor；被新边界覆盖的旧 waiter 只能在覆盖它的 MANIFEST commit 成功后完成。
6. worker 失败先关闭 DB/WAL 新准入并发布 generation sticky error，再完成/唤醒全部受影响 token；VersionSet uncertain 后不得继续尝试后继 Edit。
7. 每代际维护 outstanding descriptor 计数和 fence。RetireGeneration、StopAndSync、析构均等待 fence；最终 descriptor 完成或失败后才允许旧 WAL 代际退役。

只有第一阶段确定性测试和 TSan 通过，才进入 ready-prefix、多 boundary Edit 与 coalesce。这样能独立判断流水线本身是否改善端到端延迟，也避免把 token 所有权、异步错误传播与聚合顺序三个风险一次性耦合。

#### 本次核验状态

- 已确认四个真实 boundary 生产点：DrainCas、FlushBatch、SyncFileInPlace、SealActiveSegment；FinalSync 通过 SyncFileInPlace 触发最终提交。
- 已确认 Legacy ticket 水位和 CAS node done 当前都同时位于 WAL leader 完成链上；改造后只能表示 WAL I/O 完成，boundary 由独立 token 表达。
- 已确认 `DB::Impl` 当前 `versions_ → wal_` 声明顺序。worker 必须插在两者之间，确保析构顺序为 WAL → worker → VersionSet。
- 本节只记录代码接入门槛，未修改生产代码/测试代码，未运行编译、测试、TSan 或性能测试。
