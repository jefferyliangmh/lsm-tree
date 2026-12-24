# WAL Commit 严格持久化流水线重构实施方案

> 文档类型：实施方案 / 工程验收规范  
> 适用分支：`correctness/wal-commit-strict-durability-optimization-20261223`  
> 编制基线：`bb627fc233198407cc8424606334c208a9196291`  
> 配套审查文档：`docs/WAL-Commit严格持久化优化设计与测试计划.md`  
> 状态：**待实施**。本文定义目标协议、实施顺序和验收门槛，不代表代码已经实现或测试通过。

---

## 1. 决策摘要

本轮重构的目标是在不降低严格持久化语义的前提下，解除 WAL leader 对 MANIFEST durable-boundary 提交的同步等待，使后续 WAL group 能够在前一组等待 MANIFEST 持久化时继续执行 Append/Sync。

当前严格写入的成功条件保持不变：

1. 本物理 WAL group 对应的数据已经完成 WAL Sync；
2. 能证明该 group 的 durable boundary 已经通过 MANIFEST Append + Sync 持久化，或已被一个**已经持久化成功**且覆盖它的更高 boundary 覆盖；
3. 对应写入者才允许从严格写入 API 返回成功。

本方案采用“每个物理 WAL group 一个 completion token + 预留式有界 descriptor 队列 + DB 所有的 ManifestWorker + generation fence”的第一阶段方案。

### 1.1 第一阶段明确选择

- 保留 WAL Append/Sync leader、CAS MPSC、现有 segment prebuild 和 WAL v2 磁盘格式。
- 每个物理 WAL group 只创建一个共享 completion token；同组逻辑写者各自持有 token 引用。
- descriptor 的队列容量及字节预算必须在对应 WAL Sync 之前预留。
- WAL Sync 成功后只发布已预留 descriptor，不允许临时分配或因队列满而丢弃 descriptor。
- ManifestWorker 独立完成 MANIFEST durable-boundary 提交。
- 第一阶段每个 descriptor 独立形成一个 MANIFEST Edit；不做 Metadata Group Commit、不做跨 descriptor coalesce。
- Legacy/ticket 与 CAS 两种写路径分别保留现有 WAL I/O 完成及节点回收协议；strict 调用者额外等待 boundary token。
- StopAndSync、FinalSync、RetireGeneration 和 DB 析构必须纳入 worker drain/fence。

### 1.2 明确不做的事情

本轮不改变 WAL v2 编码，不增加 Commit marker，不改变 WriteBatch 的崩溃恢复契约，不删除 MANIFEST Sync，不把 strict 改成预算同步，也不调整默认同步参数。

本轮不以 Metadata Group Commit 作为第一阶段交付目标。只有流水线本身通过正确性、TSan 和性能验收后，才允许另立第二阶段评估 coalesce / multi-boundary Edit。

---

## 2. 范围与成功语义

### 2.1 目标路径

主要目标路径为：

- `sync_wal=true`
- `wal_sync_interval_us=0`
- `wal_bytes_per_sync=0`

同时，预算模式的后台 Sync、显式 `WriteOptions.sync`、段封口和最终 Sync 产生的 durable-boundary descriptor，也必须纳入同一 worker 生命周期管理，避免出现两套互不一致的 MANIFEST 提交路径。

### 2.2 不能改变的行为

- WAL Sync 成功不等于 DB 写入成功。
- MANIFEST durable-boundary 未提交成功时，strict API 不得返回成功。
- DB 的 MemTable Apply 与 `CompleteSequenceRange` 仍在 WAL 严格持久化成功之后执行。
- 运行期快照可见性仍由 DB 连续完成水位控制。
- WAL v2 与旧格式恢复规则保持兼容。
- segment generation/high-water 发布仍采用当前同步发布门槛；不能把 segment prebuild/high-water 发布延迟到普通 boundary worker。
- MANIFEST Append/Sync 失败后的 `commit_state_uncertain_` 语义保持 fail-closed。

### 2.3 三类 API 结果

| 结果类别 | 含义 | API/恢复要求 |
|---|---|---|
| 已确认成功 | WAL Sync 成功，且 boundary 已由 MANIFEST Sync 持久化证明 | 可以返回成功；恢复必须保留已确认数据 |
| 明确未写入 | 在任何 WAL 字节写入及不可逆 Sync 之前失败 | 返回确定失败；不得残留等待者 |
| 结果不确定 | WAL Append/Sync 或 MANIFEST 提交已经产生部分或全部持久化副作用，后续步骤失败 | 返回错误并冻结后续准入；不得把错误解释成“确定未提交”；重开按磁盘上的有效 WAL/MANIFEST 状态裁决 |

worker 失败时不得继续确认后续写入。已经 boundary committed 的 token 保持成功；尚未完成的受影响 token 以失败/结果不确定状态结束，不能永久等待。

---

## 3. 当前调用链与改造边界

严格写入的现有顺序为：

`DB::WriteInternalT -> WAL::Append/AppendBatch -> WAL Append + Sync -> CommitDurableBoundary -> VersionSet::LogAndApply(MANIFEST Append + Sync) -> MemTable Apply -> CompleteSequenceRange -> API return`

改造后：

`DB::WriteInternalT -> WAL::Append/AppendBatch -> WAL Append + Sync -> publish WAL-synced descriptor -> WAL leader releases -> caller waits group token -> ManifestWorker commits/recognizes durable boundary -> caller resumes -> MemTable Apply -> CompleteSequenceRange -> API return`

核心区别只有一点：WAL leader 不再同步等待 MANIFEST，但逻辑写者仍等待自己的 boundary completion。禁止把“leader 已释放”当成“写入已完成”。

### 3.1 四个 descriptor 生产点

| 位置 | 当前职责 | 改造要求 |
|---|---|---|
| `WAL::DrainCas` | CAS 前台 group Append/Sync，随后同步 callback，再完成 CAS 节点 | 产生独立 token/descriptor；CAS 节点的 `done` 仍只表示 WAL I/O 完成 |
| `WAL::FlushBatch` | Legacy/ticket 前台 group Append/Sync，随后同步 callback，再推进 flushed ticket | 将 WAL I/O ticket 与 boundary token 拆开；同物理组的调用者共享 token |
| `WAL::SyncFileInPlace` | 预算后台同步或最终同步，随后同步 callback | 后台 descriptor 无前台 waiter，但必须计入 generation outstanding；错误保持 sticky |
| `WAL::SealActiveSegment` | 切换活动文件后 Sync sealed handle，随后同步 callback | descriptor 捕获稳定的 generation/segment/size/sequence；worker 不得重新读取可变的活动文件状态 |

`FinalSync` 通过 `SyncFileInPlace` 产生最终 descriptor。`StopAndSync` 不得只等待 SyncLoop join 或 WAL 文件 Sync，还必须等待相关 boundary descriptor 完成或失败。

### 3.2 逻辑写批次与物理 WAL group

一个物理 WAL group 可以包含多个逻辑 Write/WriteBatch；逻辑 WriteBatch 也可能包含多条 WAL record。completion token 的粒度是**物理 WAL group**，不是每条 record，也不是每个逻辑 WriteBatch。

- 一个物理 group 对应一个 descriptor 和一个共享 token。
- 同组多个逻辑调用者分别持有 token 引用，并在 API 返回前等待它。
- 不为每条 WAL record 创建 MANIFEST descriptor。
- 不修改逻辑 WriteBatch 的恢复边界或 WAL 记录格式。

---

## 4. 核心对象与状态机

以下是协议要求，不限定具体类名、模板或智能指针类型；实施时应优先复用项目现有状态/同步原语，避免引入不必要的动态分配。

### 4.1 `WalGroupCompletion`

每个物理 WAL group 创建一个共享完成对象。其状态至少区分：

| 状态 | 意义 | 是否可允许 strict caller 返回成功 |
|---|---|---:|
| `Reserved` | descriptor 容量和 token 已预留，WAL Sync 尚未成功 | 否 |
| `WalSynced` | 对应 WAL 数据已 Sync，descriptor 已发布或正处于无失败发布路径 | 否 |
| `BoundaryCommitted` | 对应 boundary 已由 MANIFEST Sync 提交，或已被已提交的更高 boundary 覆盖 | 是 |
| `FailedBeforeSync` | Sync 前失败，且未发生不可逆 WAL 持久化副作用 | 否 |
| `FailedUncertain` | WAL Sync/MANIFEST 提交已有持久化副作用，最终证明失败或无法确认 | 否 |

实现要求：

1. 状态迁移必须单向，终态不可被后续通知覆盖。
2. 等待使用 predicate，防止虚假唤醒与丢失通知。
3. 同一 token 的多个 waiter 获得一致结果。
4. `BoundaryCommitted` 只能在 MANIFEST Append + Sync 成功后发布，或者在已确认更高 boundary 已经持久化后发布。
5. worker 失败必须唤醒所有已受影响 waiter。
6. token 不保存 CAS 节点指针、WAL 文件句柄或 DB 临时对象指针。
7. token 生命周期独立于 WAL CAS node；不得因 MANIFEST 延迟而延长 CAS 节点池对象的占用时间。

### 4.2 Durable-boundary descriptor

每个已 Sync 的物理 group 对应一个不可变 descriptor，至少包含：

- generation；
- segment；
- durable_size；
- last_sequence；
- generation 内的持久化顺序 ordinal；
- completion token / 后台完成状态；
- descriptor 所属 generation 的 outstanding 生命周期引用。

descriptor 不得保存：

- CAS node 或 hold-list 指针；
- 活动 WAL 的可变 `file_` / `segment_index_` 引用；
- 需要由 worker 重新读取才能确定的边界数据；
- 会在 worker 执行期间失效的 DB/WAL 临时对象指针。

### 4.3 Sync 顺序与乱序 callback

不能把 descriptor 的 enqueue FIFO 当作 WAL Sync 顺序。当前路径存在 callback 乱序的确定性测试证据（case53）。

实施必须提供可验证的 generation 内顺序标识：

1. ordinal 必须在对应 Sync 成功的线性化区间内生成，不能在 callback 被调度或入队时才临时生成。
2. 为所有能产生 durable-boundary 的 Sync 路径定义一致的顺序协议，包括 CAS、Legacy、后台 Sync、Seal/FinalSync。
3. descriptor 即使晚入队，worker 也必须能识别其真实顺序；不能仅依赖队列到达顺序。
4. ordinal 的分配锁/门禁不得与 queue mutex 形成反向锁序；不得在持有 queue mutex 时做文件 I/O。
5. 若具体路径无法安全取得全局 ordinal，必须先形成经过评审的等价顺序证明，再进入集成；禁止用未经证明的 ticket、sequence 最大值或 enqueue 顺序替代。

worker 应按该顺序处理同一 generation 的 descriptor。对旧 boundary 的处理必须区分：
- 当前状态尚未被更高 boundary 覆盖：提交该 descriptor 对应的 boundary；
- 当前 VersionSet 已有一个更高且**已成功 MANIFEST Sync** 的 boundary 覆盖它：可以把旧 token 标记为已覆盖完成；
- 当前状态仅观察到更高的 WAL Sync、但更高 MANIFEST 尚未成功：旧 token 不得提前完成；
- size/sequence 组合不能共同前进或违反 generation/segment 规则：进入 Corruption / sticky fail-closed，不得猜测。

### 4.4 descriptor 资源预约

descriptor 必须在不可逆 WAL Sync 之前预约，至少同时约束：

- descriptor 数量；
- token / waiter / 状态存储的字节预算；
- generation outstanding 数量；
- 队列与等待中 descriptor 的总占用，而不只是队列中尚未 dequeue 的条目。

预约应返回一个 RAII reservation。Sync 失败时释放预约；Sync 成功时将预约转化为已发布 descriptor，转化路径不得分配内存且不得失败。

队列满时的背压必须发生在 WAL Sync 之前，且不能持有 WAL `mu_`、`io_mu_`、CAS 节点池锁或 DB `memtable_mu_` 等会阻塞推进的锁。若无法预留资源，必须在 Sync 前返回明确失败；不能先 Sync 再因队列满丢失边界证明。

---

## 5. ManifestWorker 设计约束

### 5.1 所有权与职责

ManifestWorker 由 `DB::Impl` 所有，职责仅限于：

1. 取出已 Sync 且已预约的 descriptor；
2. 释放队列锁；
3. 获取 `wal_metadata_mu_`；
4. 复用现有 generation / obsolete / segment high-water / durable-boundary 校验；
5. 必要时构造一个 `VersionEdit` 并调用 `VersionSet::LogAndApply`；
6. 根据 MANIFEST 持久化结果完成 token；
7. 更新 outstanding 计数并通知 generation fence / shutdown waiter。

worker 不负责 WAL Append、WAL Sync、segment 创建、segment high-water 发布或 MemTable Apply。

### 5.2 锁序

必须遵守：

- queue mutex 仅用于预约、发布、取队列、停止状态和计数等短操作。
- worker 取到 descriptor 后先释放 queue mutex，再获取 `wal_metadata_mu_`。
- worker 不获取 WAL `mu_`、`io_mu_`、`memtable_mu_` 或 DB 写入锁。
- 不得持有 queue mutex 执行 MANIFEST 文件 I/O、等待 token、等待 WAL Sync 或等待 generation fence。
- `wal_metadata_mu_` 下继续复用当前 VersionSet 提交规则；不能绕过 Flush/replay-floor/obsolete 与 boundary 之间的串行化。
- descriptor 预约等待不能持有 WAL I/O 锁。
- 不允许出现 `wal_metadata_mu_ -> queue mutex` 与 `queue mutex -> wal_metadata_mu_` 的环形等待。

### 5.3 MANIFEST 提交策略

第一阶段严格限制为：

- 一个 descriptor 对应一个独立 boundary Edit；
- 不跨 descriptor 合并；
- 不 coalesce ready-prefix；
- 不把多个 generation/segment boundary 拼到一个 Edit；
- 不因减少 MANIFEST Sync 次数而改变现有持久化证明粒度。

`VersionEdit::WalDurableBoundaries()` 的多 boundary 能力仅保留为后续阶段可能使用的基础，不是第一阶段启用它的理由。

### 5.4 错误传播与 fail-closed

以下事件均视为 worker/metadata commit 故障：

- MANIFEST Append 失败；
- MANIFEST Sync 失败；
- `VersionSet::LogAndApply` 抛异常；
- descriptor 与当前 generation/segment 状态不一致；
- ordinal 缺口无法在规定超时/关闭条件下解释；
- descriptor 发布协议被破坏。

故障处理顺序：

1. 在受保护状态下设置 DB/WAL/generation sticky failure，关闭后续写入准入。
2. 阻止后续 descriptor 形成成功提交；不得继续对 uncertain VersionSet 追加后继 Edit。
3. 当前失败 Edit 覆盖的 token 置为 `FailedUncertain`。
4. 所有已 Sync、尚未 boundary committed 的受影响 token 均被唤醒并得到失败/不确定结果。
5. 未 Sync 的预约按失败路径释放，不得留下永久计数。
6. generation fence 与 StopAndSync 获得错误结果；不得误报成功。
7. 不回滚或伪造已经完成的 WAL Sync；恢复时以磁盘有效状态裁决。

已成功 MANIFEST Sync 的 token 不得被后续 unrelated failure 改写为失败。

---

## 6. WAL 两类 leader 的拆分要求

### 6.1 Legacy / ticket 路径

当前 `flushed_ticket_` 位于 leader 完成链上。改造后：

- `flushed_ticket_` 只表达 WAL I/O 完成，不代表 MANIFEST boundary 完成。
- 为物理 FlushBatch 的 ticket 区间关联一个共享 token。
- leader 在 WAL Sync 成功并发布 descriptor 后，按现有规则推进 WAL I/O ticket、释放 leader 身份。
- 所有属于该物理 group 的调用者在 API 返回前等待共享 token。
- Append/Sync 失败仍按现有 ticket/sticky-error 规则广播；不能留下只等待 boundary 的 follower。

不得只在 leader 线程等待 token，否则后续 group 仍然被串行阻塞，pipeline 没有实现。

### 6.2 CAS MPSC 路径

当前 CAS 节点有 writer/consumer 引用、abandon 占位、队列推进与回收规则。改造后：

- `cas_flushed_seq_` 与节点 `done` 仍只表达 WAL I/O 完成。
- WAL Sync 成功后发布独立 descriptor/token。
- 节点按原有 ref 规则完成和回收；metadata worker 不保存、不访问 CAS node。
- 每个 strict 写者持有自己的 token 引用，在返回前等待 boundary completion。
- 不得把 `CasNode::done` 改成 boundary completion。
- 不得让 MANIFEST worker 延长 MPSC 节点池对象寿命。
- CAS batch reserve、abandon、队列 hole、leader 接管及节点复用语义不得改变。

---

## 7. DB 对象布局与生命周期

### 7.1 成员声明顺序

当前关键成员关系为：

`wal_metadata_mu_ -> versions_ -> wal_`

worker 插入后的目标顺序为：

`wal_metadata_mu_ -> versions_ -> manifest_worker_ -> wal_`

C++ 成员按声明逆序析构，因此预期次序为：

1. `wal_` 先停止并完成最终 Sync descriptor 的发布；
2. `manifest_worker_` 随后 drain 并 join；
3. `versions_` 最后析构；
4. `wal_metadata_mu_` 仍在 worker 生命周期内有效。

不能把 worker 声明在 VersionSet 之前，也不能让 worker 先于 WAL 停止。若实现采用显式 Start/Stop，成员顺序仍必须保证最坏析构路径安全。

### 7.2 StopAndSync

目标顺序：

1. 关闭 WAL writer admission；
2. 通知并 join budget SyncLoop（若存在）；
3. 执行幂等 `FinalSync`；
4. FinalSync 成功产生的 descriptor 必须发布到仍可接收任务的 worker；
5. 等待当前 generation outstanding descriptor 全部进入成功或失败终态；
6. 汇总 WAL 与 boundary worker 的 sticky error；
7. 返回最终状态。

不得在 FinalSync 前停止 worker；不得把“SyncLoop 已退出”当作“boundary 已完成”。

### 7.3 RetireGeneration / Rotate / Reset

- 先关闭旧 generation admission。
- 等待既有 writer、leader、CAS drain 和 WAL I/O 排空。
- 完成旧 generation 最终 Sync，并发布最终 descriptor。
- 等待旧 generation fence，即 outstanding descriptor 全部完成或失败。
- 只有 fence 成功且现有 replacement 校验通过，才能提交旧 generation obsolete / 完成代际切换。
- fence 失败时旧代际 fail-closed，不得提前替换或释放其资源。
- generation fence 必须按 generation 计数，不能只等待全局 queue empty；新 generation 的任务不能掩盖旧 generation 未完成任务。

### 7.4 DB Close / destructor

- DB 显式析构逻辑和成员析构逻辑都要覆盖 worker backlog。
- DB 显式析构阶段若会 Flush/Compact，worker 必须保持可用。
- WAL 析构触发 FinalSync 时，worker 仍可接收 descriptor。
- worker drain/join 后 VersionSet 才能析构。
- worker 对 DB/VersionSet 的引用不得越过其生命周期。
- 析构函数不能吞掉本应由显式 Close/StopAndSync 返回的持久化错误；需要明确区分显式关闭可报告错误与析构兜底行为。

---

## 8. 分阶段实施计划与准入门禁

### 阶段 0：实现前基线与测试接缝

**工作项**

- 再核对目标分支 HEAD 与工作区文件，确保源码和审查基线一致。
- 将四个 boundary 生产点、所有 callback 调用者、StopAndSync、RetireGeneration、DB 析构画成实际调用关系。
- 确认 Sync ordinal 的线性化点和锁保护范围。
- 确认 descriptor reservation 等待点不会持有 WAL/DB 热路径锁。
- 增加可控测试 seam：暂停 worker、阻塞 MANIFEST Append/Sync、注入 Append/Sync 错误、读取 queue/outstanding 计数。
- 记录 strict 单线程与 2/4/8 线程匹配配置基线。

**阶段门禁**

没有可证明的 ordinal 顺序、descriptor Sync 前预约、worker 生命周期顺序，不进入生产路径接入。

### 阶段 1：完成对象与有界队列

**工作项**

- 实现 completion state 与等待/通知。
- 实现 descriptor reservation RAII。
- 实现数量和字节双上界。
- 实现发布后不可丢弃的 descriptor 所有权。
- 实现队列关闭、失败广播和 outstanding 计数。
- 先通过独立单元测试验证状态机和 reservation，不接管真实 WAL callback。

**阶段门禁**

- reservation 成功/取消/提交无泄漏；
- 队列满在 Sync 前产生背压；
- 已 Sync descriptor 不存在失败发布路径；
- token 终态单调、多个 waiter 结果一致；
- 所有失败路径 outstanding 计数归零或保留可诊断的失败终态。

### 阶段 2：ManifestWorker 与 VersionSet 集成

**工作项**

- 将 worker 放入 DB::Impl，明确构造、启动、停止、析构顺序。
- worker 复用 `CommitWalDurableBoundary` 的校验语义，必要时将回调结果细化为 applied/already-durable/stale-covered/invalid 等可判别结果。
- 一个 descriptor 一个 VersionEdit；不合并。
- 实现 worker sticky failure、唤醒所有等待者和 generation fence。
- 处理 ordinal 到达乱序、缺口等待和关闭排空。

**阶段门禁**

- 不持 queue mutex 进入 VersionSet；
- 不发生 queue/wal_metadata 锁环；
- MANIFEST 失败后所有相关 waiter 被唤醒；
- 旧 boundary 只有在自身提交成功或被已持久化的更高 boundary 覆盖后才能完成。

### 阶段 3：Legacy/ticket 路径接入

**工作项**

- 将 `flushed_ticket_` 限定为 WAL I/O 水位。
- 建立物理 FlushBatch 与 token/ticket 区间关联。
- leader 在 descriptor 发布后即可退出，不等待 MANIFEST。
- follower 在返回前等待共享 token。
- 覆盖 strict sync、显式 sync、batch 聚合、Append 失败和 MANIFEST 失败。

**阶段门禁**

- 严格写入成功条件不变；
- leader 等待 MANIFEST 的持锁/占位时间从路径中消除；
- 同组 waiter 无遗漏且结果一致；
- 不引入 completion slot 双重递减或 ticket 永久等待。

### 阶段 4：CAS 路径接入

**工作项**

- 拆分 CAS WAL I/O 完成与 boundary completion。
- CAS node `done`、ref、abandon、hold list、回收顺序保持原义。
- token 归属于写者/物理 group，不归属于 CAS node。
- 覆盖批量 reserve、部分 abandon、leader 接管及并发 waiter。

**阶段门禁**

- TSan 无数据竞争；
- 节点回收不依赖 MANIFEST worker；
- strict 写者不在 boundary commit 前成功返回；
- worker backlog 不导致 CAS 节点池耗尽。

### 阶段 5：后台 Sync、Seal、FinalSync 与代际 fence

**工作项**

- 将 `SyncFileInPlace`、`SealActiveSegment` 的 boundary 结果纳入统一 descriptor 协议。
- 后台 descriptor 无前台 waiter但计入 outstanding。
- 实现 StopAndSync 最终 drain。
- 实现 RetireGeneration / Rotate / Reset generation fence。
- 验证 DB Close/destructor 成员逆序析构。

**阶段门禁**

- worker backlog 下 StopAndSync 不提前成功；
- worker backlog 下 generation 不提前 obsolete；
- destructor 不访问已析构 VersionSet；
- 最终 Sync descriptor 不会投递到已停止 worker。

### 阶段 6：确定性测试与完整回归

按第 9 节 AUD-T01 至 AUD-T12 全部通过后，才允许进入性能验收。

### 阶段 7：性能测量与第二阶段决策

- 先测第一阶段 pipeline，不引入 coalesce。
- 若单线程负担过大，先优化 token/queue 通知与分配，不改变持久化语义。
- 只有第一阶段正确性、TSan、资源上界和性能测量均通过，才单独评估 ready-prefix / multi-boundary Edit / Metadata Group Commit。

---

## 9. 确定性测试矩阵（强制）

下表是第一阶段合入门槛，不可用一般压力测试替代。

| ID | 测试场景 | 核心断言 |
|---|---|---|
| AUD-T01 | 暂停 metadata worker；strict group N 已 WAL Sync，N+1 继续 Append/Sync | N/N+1 均不得提前返回成功；WAL leader 不被 N 的 MANIFEST 等待占住 |
| AUD-T02 | 同段较新 boundary callback 先到、较旧 callback 后到 | 按真实 ordinal/持久化状态处理；旧 token 只能在自身提交或已持久化的更高 boundary 覆盖后成功 |
| AUD-T03 | 复用 case53 跨 segment callback 乱序 | 不按 enqueue FIFO 错误拒绝；MANIFEST durable state 与 segment/sequence 关系一致 |
| AUD-T04 | 多 descriptor 同段连续推进（第一阶段逐个 Edit） | 每个 token 对应正确的 boundary commit；不因 callback 晚到错误完成或重复递减 |
| AUD-T05 | 多 segment / generation 的顺序与状态边界 | generation transition、segment high-water 和全局 sequence 单调校验不被绕过；非法组合 fail-closed |
| AUD-T06 | MANIFEST Append 失败、MANIFEST Sync 失败、LogAndApply 抛异常 | 受影响 waiter 全部失败/unknown；sticky failure 生效；无后继成功确认；重开恢复符合磁盘状态 |
| AUD-T07 | reservation 槽满、字节预算满、分配失败 | 失败发生在 WAL Sync 前；不丢失已 Sync descriptor；没有永久 waiter/计数泄漏 |
| AUD-T08 | Reset/Rotate/RetireGeneration 与 worker backlog 并发 | admission 关闭后无旧 generation 新 descriptor；最终 descriptor 排空后才能 obsolete |
| AUD-T09 | DB Close/destructor 时 queue 有 backlog | WAL FinalSync 可发布 descriptor；worker drain/join 后 VersionSet 才析构；无 UAF/丢任务 |
| AUD-T10 | worker 运行期间触发 WAL/DB sticky error | 全部受影响 waiter 唤醒；无后继成功、无死锁、无永久 outstanding |
| AUD-T11 | read-only recovery、crash/reopen、WAL v2/legacy | 只读路径无写入副作用；磁盘格式不变；已确认数据恢复；不改变现有未确认结果语义 |
| AUD-T12 | 长 MANIFEST Sync 与高负载 descriptor 队列 | 数量/字节双上界生效；背压可恢复；单线程、P99、RSS、CPU/op 可测且达到验收门槛 |

### 9.1 必须保留并回归的既有测试

以下既有覆盖不能因新增测试而删除或弱化：

- `TestWalMetadataCallbacksAndStickyFailure`
- `TestWalDurableBoundaryTracksExactSequence`
- `TestWalSyncThenManifestBoundarySyncFailure`
- `TestWalBoundaryCallbacksCommitOutOfOrderDeterministically`
- transactional WAL reset / old FinalSync failure 相关测试
- completion reservation / allocation failure 相关测试
- WAL recovery、DB integrity、snapshot、concurrent write/read 相关 smoke

新增测试应使用确定性 latch/barrier/fault injection 控制时序，避免使用 sleep 作为唯一竞态触发手段。

---

## 10. 测量设计与性能验收

### 10.1 必须分开的测量阶段

每次写入/物理 group 至少区分：

- WAL Append；
- WAL Sync；
- descriptor reservation wait；
- metadata queue wait；
- MANIFEST Edit 构建/校验；
- MANIFEST Append；
- MANIFEST Sync；
- boundary token wait；
- DB MemTable Apply；
- `CompleteSequenceRange`；
- API end-to-end latency。

禁止把重叠等待重复相加；阶段耗时和端到端耗时必须标注统计口径。

### 10.2 必须输出的计数与分布

- WAL 物理 group 数、逻辑写者数、每 group record 数；
- WAL Sync 次数与耗时分布；
- MANIFEST Append/Sync 次数与耗时分布；
- descriptor reserve 成功/失败/等待次数；
- queue depth 与 bytes peak；
- worker backlog、最老 descriptor age；
- outstanding descriptors / generations；
- boundary waiter 数、等待延迟；
- applied / already-durable / stale-covered descriptor 数；
- sticky failure 与结果不确定计数；
- 每 group 从 WAL Sync 到 boundary committed 的延迟。

### 10.3 对照矩阵

至少覆盖：

- strict 单线程 Put；
- strict 单线程 WriteBatch；
- strict 2/4/8 writers；
- batch 1/16/64；
- Legacy 与 CAS；
- direct-encode 与非 direct-encode（若配置可用）；
- MANIFEST 正常与人为延迟场景；
- 预算模式后台 Sync smoke；
- Close/Rotate backlog 压力场景。

strict 对照必须使用实际参数 `sync_wal=1, wal_sync_interval_us=0, wal_bytes_per_sync=0`。现有 WriteBatch benchmark 完整调用形式为：

```bash
./build-linux/lsm_bench_wb 2 100 1000 1 1 0 0
```

每组日志必须能核验实际 `sync_policy`、`wal_sync_interval_us` 和 `wal_bytes_per_sync`，不能仅凭环境变量或 workflow label 推断。

### 10.4 建议验收门槛

以同一机器、同一编译器、同一构建选项、同一数据规模的基线对照：

- 正确性、WAL recovery、DB integrity、TSan 全部通过是硬门槛。
- descriptor 数量与字节占用不得超过配置上限；长时间 MANIFEST 阻塞时内存仍有界。
- strict 单线程吞吐回退建议不超过 5%；单线程 P99 回退建议不超过 10%。超出必须解释并优化，不能用并发收益掩盖。
- 多线程 strict 吞吐与 P50/P99 必须报告完整原始结果；pipeline 的收益必须来自 WAL group 重叠，而不是同步策略变化。
- RSS、CPU/op 与队列等待必须独立报告；不能只给 ops/s。
- 若没有稳定、可重复的并发收益，第一阶段仍需以正确性和复杂度成本为依据决定是否保留，不得直接叠加第二阶段 Group Commit。

上述百分比是本实施方案建议的项目门槛；如项目已有更严格的 benchmark 回归门禁，以更严格者为准。

---

## 11. CI 与提交规则

### 11.1 必需 CI

生产代码或测试代码有改动时：

- Linux GCC Release 全目标构建；
- WAL/recovery/DB/snapshot/integrity 相关回归；
- Linux TSan Debug 并发/WAL/快照/DB 完整性 smoke；
- 相关 benchmark smoke；
- 只有性能阶段才运行完整专项性能矩阵。

当前阶段按项目既定策略暂缓 Windows MSVC；合并主分支前补充 Windows 整体验证。不得通过关闭 Linux TSan、WAL/DB/snapshot/integrity smoke 来缩短 CI。

### 11.2 CI 失败分类

必须阅读全文并区分：

- 生产代码编译失败；
- correctness/regression 失败；
- TSan 报告；
- benchmark 参数/脚本错误；
- benchmark timeout；
- runner/基础设施故障。

脚本入口失败不应误报为库 correctness 失败；同样，脚本修复后未重新运行不能标记为已验证。

### 11.3 提交策略

- 先完整审查同类入口与调用链，再集中修改。
- 第一阶段完整实现后集中执行测试。
- 修复同一轮发现的问题后再形成集成提交，避免逐项提交和频繁触发 CI。
- 纯文档提交可使用 `[skip ci]`。
- 每次交付提供文件修改记录（`+` / `-`）、commit SHA、CI run/job 状态、测试数量和性能数据。
- 明确区分已实现、已验证、未验证和待处理事项。

---

## 12. 风险清单与禁止实现方式

| 风险 | 禁止做法 | 必须采取的措施 |
|---|---|---|
| 严格语义被削弱 | WAL Sync 成功即返回成功 | caller 等 boundary token |
| descriptor 丢失 | Sync 后再尝试分配/入队 | Sync 前 reservation，Sync 后无失败发布 |
| callback 乱序 | 使用 enqueue FIFO 或最大 sequence 猜测 | 定义可证明的 ordinal/边界顺序 |
| stale boundary 误完成 | callback 返回 OK 就立刻完成旧 token | 确认自身 MANIFEST commit 或已持久化更高 boundary 覆盖 |
| MANIFEST uncertain | 继续追加后续 Edit | sticky fail-closed，唤醒所有受影响 waiter |
| CAS node 生命周期混淆 | worker 持有 CAS node / 把 node done 改为 boundary done | CAS I/O 与 token 生命周期彻底分离 |
| 队列背压死锁 | 持有 WAL I/O 锁等待 reservation | Sync 前、无热路径锁地预约 |
| generation 提前退役 | queue empty 即视为某代际完成 | generation outstanding fence |
| 关闭顺序错误 | 先停 worker 再 FinalSync | WAL 最终 descriptor 发布后再 drain worker |
| 测量失真 | 将 queue wait 计入 WAL Sync 或重复求和 | 各阶段独立计时，明确统计口径 |
| 过早复杂化 | 第一阶段同步启用 Group Commit/coalesce | 先验证独立 descriptor pipeline |

---

## 13. 交付清单

第一阶段完成时，交付必须包含：

- [ ] `WalGroupCompletion` 状态机及多 waiter 测试；
- [ ] descriptor reservation RAII 与数量/字节双上界；
- [ ] 不丢失已 Sync descriptor 的发布机制；
- [ ] ManifestWorker 与 VersionSet 集成；
- [ ] generation ordinal/乱序处理证明及实现；
- [ ] Legacy/ticket 路径改造；
- [ ] CAS MPSC 路径改造，节点所有权不变；
- [ ] 后台 Sync、Seal、FinalSync 统一 descriptor 生命周期；
- [ ] StopAndSync、RetireGeneration、DB Close/destructor fence；
- [ ] AUD-T01 至 AUD-T12；
- [ ] Linux GCC 与 Linux TSan 完整结果；
- [ ] strict 单线程及并发性能 A/B、P99、RSS、CPU/op；
- [ ] 修改记录、提交 SHA 与 CI run 链接。

## 14. 当前状态与下一步

截至编制基线 `bb627fc233198407cc8424606334c208a9196291`：

- 已完成：strict WAL 写入、Legacy/CAS leader、boundary callback、MANIFEST 状态机、恢复边界、generation 生命周期及 DB 锁序的定向审查；已识别四个 boundary 生产点；已明确 worker 成员析构顺序；已核对 CAS node 与 completion token 必须分离。
- 尚未实现：completion token、descriptor reservation/queue、ManifestWorker、ordinal reorder、Legacy/CAS 双路径接入、generation fence 与新增确定性测试。
- 尚未验证：新协议的编译正确性、Linux TSan、AUD-T01 至 AUD-T12、队列资源上界和性能 A/B。
- 本文是待执行的实现规范，不是实现完成报告。

下一步直接从阶段 0 和阶段 1 开始：在实际源码中确认 Sync ordinal 线性化点与 reservation 等待锁范围，然后实现 completion state 和有界 descriptor reservation。完成状态机单元测试后，按阶段 2 至阶段 5 接入生产路径，最后统一执行阶段 6/7 的测试与测量。
