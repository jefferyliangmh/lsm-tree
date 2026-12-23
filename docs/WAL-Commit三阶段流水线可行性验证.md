# WAL-Commit 三阶段流水线可行性验证与结构修订

> 日期：2026-12-23  
> 分支：`correctness/wal-commit-strict-durability-optimization-20261223`  
> 基线 HEAD：`52d3389308e1de32181f3de40b3d048398f454c6`  
> 本文是实施前设计验证记录；没有修改生产代码或测试代码。

## 1. 结论

**三阶段流水线在结构上可行，建议采用；但不应把 DB 阶段简单定义为“左右枝都完成后才开始”。**

建议把 DB 工作拆成两个不同语义的动作：

1. **MemTable Apply**：WAL durable 后即可开始，与 MANIFEST commit 并行。
2. **Sequence Publish / API Complete**：只有 WAL durable、MANIFEST durable、MemTable Apply 三者全部完成后，才能发布连续完成水位并向严格写入调用者返回成功。

这使同一逻辑任务的 DB 插入可以与其 MANIFEST Sync 重叠；而用户原方案中的“左右枝对正后 DB 批量处理”，应落实为最终提交/发布汇合点，而不是把 MemTable 插入也推迟到 MANIFEST 之后。

建议将结构称为：

**WAL Durable / MANIFEST Durable / DB Apply 三阶段 DAG + 严格完成汇合点。**

这不是必须建立三个独立线程池。首版只需一个 MANIFEST worker；WAL 继续使用现有 leader/CAS 写路径；DB Apply 由原始 WriteInternal 调用线程在 WAL durable 后执行。这样避免额外 DB 队列和调度开销。

## 2. 当前代码约束核对

本次再次核对当前分支的 WAL、DB 写入、MemTable、完成水位和读路径，确认：

### 2.1 当前调用顺序

当前 `DB::WriteInternalT` 的严格路径为：

```text
预留 completed_ranges_ 容量槽
  -> WAL Append/AppendBatch
     -> WAL Append + Sync
     -> CommitDurableBoundary 同步回调
        -> wal_metadata_mu_
        -> VersionSet::LogAndApply
        -> MANIFEST Append + Sync
  -> MemTable Apply
  -> CompleteSequenceRange
  -> Write 返回成功
```

因此 WAL leader 当前被同步 durable-boundary callback 的完成时间约束。若 callback 改为只登记任务并立即返回，必须给每个物理 WAL group 保留独立 completion token，不能把“登记成功”误认为 MANIFEST 已持久化。

### 2.2 提前 MemTable Apply 后可以继续隐藏未提交数据

代码提供了一个重要的安全基础：

- `DB::WriteInternalT` 在 WAL 调用前预约 `completion_slots_inflight_`，并预留 `completed_ranges_` 容量。
- `CompleteSequenceRange(first,last)` 在 `watermark_mu_` 下维护连续完成前缀；乱序完成区间先进入挂起集合，不能让较大 sequence 越过较小空洞。
- 隐式 `Get/MultiGet` 通过 `completed_seq_` 取得读水位；`GetAtSequence` 在固定 SuperVersion 后采样该水位。
- MemTable 的 MVCC 查询按 `seq <= snap_seq` 过滤记录。
- SkipList MemTable 的 Add 自带分片锁，可并发 Add；AppendOnly/flat MemTable 仍需 DB 层串行保护。
- Range tombstone 与 Merge operand 的元数据容器也有自己的互斥保护，并按 snapshot sequence 过滤。

因此可以采用：

```text
WAL Sync 完成
  -> MemTable Apply（此时不调用 CompleteSequenceRange）
  -> 等待 MANIFEST durable
  -> CompleteSequenceRange
  -> API 返回成功
```

只要没有提前调用 `CompleteSequenceRange`，刚插入 MemTable 的新 sequence 高于 `completed_seq_`，隐式读和基于该水位创建的快照不会提前观察到它。MANIFEST 失败时，必须冻结写路径并保持连续完成水位不前进。

**特别注意：** MANIFEST 失败发生在 MemTable 已 Apply 之后时，不能照搬当前 WAL Append 失败路径调用 `CompleteSequenceRange` 来“消费序列号”。那会有机会把尚未满足严格持久化条件的数据发布给读者。必须增加“取消完成预约但不推进水位”的失败路径，并将实例标记为必须重开恢复。

### 2.3 MemTable 并发限制

- SkipList 类型支持多写者并发 Add。
- AppendOnly/flat 类型的 Add 由 `memtable_mu_` 串行化。

首版不应为流水线新增独立 DB Apply 线程池。沿用现有 WriteInternal 调用线程最稳妥，也最少改变 MemTable 生命周期、锁序和异常处理。

## 3. 推荐任务模型

必须区分逻辑写请求、物理 WAL group 和 MANIFEST Edit：

### 3.1 三种对象

```cpp
struct LogicalWriteCompletion {
    SequenceRange sequence_range;
    WalGroupCompletion* wal_group;
    bool memtable_applied;
};

struct WalGroupCompletion {
    WalBoundary boundary;       // generation/segment/durable_size/last_sequence
    uint64_t durable_ordinal;   // WAL 实际 Sync 顺序，不是 callback 到达顺序
    CompletionState manifest_state;
    std::vector<LogicalWriteCompletion*> waiters;
};

struct ManifestEditBatch {
    std::vector<WalGroupCompletion*> covered_groups;
    std::vector<WalBoundary> final_boundaries;
};
```

以上为概念结构，不是要求照搬的最终 C++ ABI。实际实现应使用 RAII/shared ownership 或稳定池槽，避免裸指针生命周期问题。

### 3.2 对正关系

- 一个物理 WAL group 可以包含多个逻辑写请求；这些请求共享 WAL durable 和 MANIFEST boundary 完成状态，但各自有独立的 MemTable Apply 与 sequence range。
- 一个 MANIFEST Edit 可以覆盖多个物理 WAL group；Edit 成功后，所有被覆盖 group 的 MANIFEST completion 同时成功。
- 同一 segment 的多个 boundary 可以折叠到最新有效边界；被折叠的旧 group waiter 仍必须保留，并随覆盖它们的 Edit 一起完成。
- 不能通过两个队列的相同下标配对；必须通过稳定 ID、sequence range、generation/segment 和 boundary coverage 关联。

## 4. 三阶段运行协议

### 阶段 A：WAL Durable

1. 在进入不可逆 WAL Sync 前预留 descriptor/completion 槽及所需内存。
2. WAL leader 按现有顺序完成 Append + Sync。
3. 捕获精确的 generation、segment、durable_size、last_sequence。
4. 将物理 group 标记为 WAL durable，并发布可供 DB 调用线程取得的 completion handle。
5. 释放 WAL leader 身份；不得持有 WAL `mu_`/`io_mu_` 等待 MANIFEST。
6. DB 调用线程收到 WAL durable 后可以立即开始 MemTable Apply。

descriptor 资源必须在 Sync 前预留。若 Sync 成功后才发现队列满或内存分配失败，必须立即冻结当前代际并将结果标为 unknown，不能丢弃已 Sync 的 descriptor。

### 阶段 B：MANIFEST Durable

1. 独立 worker 消费已 WAL Sync 的 descriptor。
2. worker 不持队列锁做 I/O；先取出批次，再释放队列锁。
3. 继续通过 `wal_metadata_mu_` 与 Flush/replay-floor/obsolete 提交串行化。
4. 首版每个 descriptor 独立执行 MANIFEST Append + Sync；确认正确后才启用多 descriptor 合并。
5. worker 失败时，先发布 DB/WAL sticky failure、关闭准入，再唤醒所有受影响 waiter。
6. 一个 Edit 覆盖的所有 group 共享同一个 Append + Sync 结果；失败/Sync 不确定时全部失败或 unknown，不允许部分成功。

### 阶段 C：DB Apply 与最终完成

1. 每个逻辑写请求在 WAL durable 后执行自己的 MemTable Apply。
2. Apply 完成只设置该请求的 `memtable_applied` 状态，不推进 `completed_seq_`。
3. 等待该请求所属物理 WAL group 的 MANIFEST completion。
4. 只有 `wal_durable && manifest_durable && memtable_applied` 才调用 `CompleteSequenceRange`。
5. `CompleteSequenceRange` 仍按连续前缀规则发布；乱序完成不能跨过空洞。
6. 之后才允许严格 API 返回成功。

这样，同一请求的 MemTable 插入与 MANIFEST Sync 可以重叠；不同请求的 WAL Sync、MANIFEST Sync 和 MemTable Apply 也能形成跨批次流水线。

## 5. 关键修订：durable ordinal

本库已有 case53 证明跨 segment 的 durable-boundary callback 可以乱序到达。因此不能按 callback enqueue FIFO 或两个队列的相同位置进行对正。

建议给每个物理 WAL durable group 分配单调递增的 `durable_ordinal`：

- ordinal 必须反映 WAL 文件实际 Append/Sync 的序列化顺序，而不是 callback 执行或入队时间。
- descriptor 槽在 Sync 前预留。
- ordinal 在与 WAL I/O 顺序一致的受保护位置分配；descriptor 即使在锁外迟到发布，worker 仍按 ordinal 消费。
- worker 可以等待较早 ordinal 的 descriptor 发布，不能让后到的较新 ordinal 永久越过尚未登记的前序任务。
- 同段 boundary 可以 coalesce；跨 segment/generation 的最终边界仍必须符合 VersionSet 的全局 sequence 单调性和 segment 发布前置条件。

实现前必须把 legacy/ticket、CAS leader、预算 SyncLoop、SealActiveSegment、FinalSync 的 ordinal 分配点统一审查。不能只给前台 Append 路径分配 ordinal 而遗漏后台/封段事件。

## 6. 失败与回收协议

### 6.1 MANIFEST 失败

若 MemTable 已 Apply 但 MANIFEST 失败：

- 不调用 `CompleteSequenceRange`。
- 取消该逻辑请求已预约的 completion slot，但不推进 `next_expected_` 或 `completed_seq_`。
- 设置实例级 recovery-required/sticky failure，关闭后续写入准入。
- 已 Apply 的未发布数据继续留在活动 WAL/MemTable 中；禁止 Flush/Rotate/Compaction 将其作为已确认前缀清理。
- 所有受影响 group token 返回失败或 unknown。
- 重开后由权威 MANIFEST durable boundary 决定恢复前缀。

当前 `memtable_apply_failed_` 已承担“禁止最终 flush、保留 WAL、要求重开”的保护作用，但语义名称不完全匹配。实现时应评估增加统一的 `write_path_recovery_required_`，或明确扩展现有 sticky failure 的语义，避免某条后台维护路径遗漏检查。

### 6.2 资源与生命周期

- 队列同时按 descriptor 数量和字节数设硬上限。
- 队列满时的等待不得持有 WAL I/O 锁或队列锁。
- 每个 waiter 的 completion slot 必须可证明恰好释放一次。
- `StopAndSync`、`RetireGeneration`、DB Close 必须使用 generation fence/drain。
- WAL FinalSync callback 必须仍可向 worker 提交 descriptor；worker drain/join 后 VersionSet 才能析构。
- Segment high-water 发布仍同步完成，不得进入普通 boundary batch。
- worker 不取 `memtable_mu_`，锁序仍保持 `memtable_mu_ -> wal_metadata_mu_ -> VersionSet` 的既有方向。

## 7. 小模型验证

使用抽象事件调度模型验证三阶段重叠和完成门槛。模型不是 LSM-Tree 代码，也不模拟 C++ 原子内存序或真实文件系统。

### 7.1 调度模型

| 参数 | 模型值 |
|---|---:|
| 逻辑任务数 | 5,000 |
| WAL 单组服务时间 | 80 µs |
| MANIFEST 单组服务时间 | 220 µs |
| DB Apply 单组服务时间 | 55 µs |
| DB Apply 并发 worker | 4 |
| 在途任务上限 | 256 |

| 结果 | 模型值 |
|---|---:|
| 串行总耗时 | 1,775 ms |
| 理想流水线耗时 | 约 1,100 ms |
| 有界队列模拟耗时 | 约 1,099 ms |
| 模型吞吐倍率 | 约 1.62x |
| MANIFEST 等待队列峰值 | 255 |
| DB Apply 等待队列峰值 | 1 |
| 在途任务峰值 | 256 |

该模型中 MANIFEST 是最慢阶段，因而决定流水线稳态吞吐。队列达到上限后，准入背压限制 WAL 继续领先；没有无限堆积。该 1.62x 仅说明给定服务时间下的理论重叠收益，不是本库实测性能，不得作为性能承诺。

### 7.2 随机状态检查

抽象模型另执行了：
- 10,000 组、每组 64 个任务的随机阶段完成时序检查；
- 10,000 个不同 MANIFEST 失败位置的 fail-closed 状态检查。

检查的不变量：
- MANIFEST 与 DB Apply 都只能在 WAL durable 后开始；
- API 成功要求 WAL durable、MANIFEST durable、DB Apply 全部完成；
- 连续可见水位只能推进到连续完成前缀；
- MANIFEST 失败位置及其后的任务不能被报告为成功。

结果：抽象断言全部通过。

**限制：**这些是模型级状态/调度检查，不是对 C++ 线程安全、锁顺序、原子内存序、真实 I/O 失败或仓库代码的验证。独立 C++ 并发原型尚未编译和运行，因此不能将其计入通过项。

## 8. 性能边界与预期

流水线稳态吞吐受最慢阶段限制：

```text
throughput ≈ 1 / max(WAL service, MANIFEST service, DB Apply service)
```

因此：
- MANIFEST 明显慢于 WAL 和 DB Apply 时，流水线可隐藏两阶段的等待与计算时间。
- WAL 已是瓶颈时，收益有限。
- 单线程严格写入没有跨请求重叠，新增 token、通知和 worker 可能使其退化；必须作为负担测试。
- 首版每个 descriptor 独立 MANIFEST commit，主要验证正确性与 WAL/DB 重叠；第二阶段再启用 Group Commit，减少 MANIFEST Sync 和候选 metadata 状态复制。
- 必须报告 WAL Append/Sync、metadata queue wait、MANIFEST Append/Sync、DB Apply、final completion wait 的分项耗时；不能把它们合并为一个“提交耗时”。

## 9. 实施前必须通过的门禁

1. 为每个物理 WAL group 建立稳定 completion token，并把 token 正确传递给该物理组的所有逻辑写请求。
2. WAL leader 在 WAL Sync 后即可释放，不等待 MANIFEST；legacy/ticket 与 CAS 两条路径语义一致。
3. DB Apply 提前执行，但 `CompleteSequenceRange` 延后到 MANIFEST 成功之后。
4. 新增“取消 completion reservation、不推进连续水位”的失败路径。
5. durable ordinal 覆盖前台 Sync、预算后台 Sync、Seal/FinalSync，且不会因 callback 乱序而错配。
6. MANIFEST worker 失败时 sticky failure 先于 waiter 唤醒发布。
7. generation fence、DB Close/析构顺序、队列有界性、锁序审查通过。
8. 新增确定性测试覆盖三阶段所有完成顺序、跨 segment 乱序、coalesce waiter、MANIFEST Append/Sync 失败、队列满、代际切换和 Close。
9. Linux 单测、故障注入、TSan 通过后，才进入性能 A/B；Windows 测试按本专项既定策略延后到合并前。

## 10. 当前裁决

**架构可行，建议进入“实施协议细化”而不是立即编码。**

最重要的修订是：DB 的 MemTable Apply 在 WAL durable 后提前执行；DB 的可见性发布与 API 成功仍然等待 MANIFEST durable。该设计利用本库现有的 MVCC sequence filter 和连续完成水位，避免把尚未严格提交的数据提前暴露。

尚未完成：
- C++ 独立并发原型的编译与运行；
- 将 ordinal 精确映射到四类 WAL durable 事件的源码级实现点审查；
- completion reservation abort 的代码设计与故障测试；
- 三阶段真实仓库实现、Linux/TSan 与性能 A/B。

本次没有修改生产代码或测试代码，不需要编译、测试或触发 CI。


## 11. 源码级 ordinal 路径映射（第二轮审查）

本节将 ordinal 方案落实到当前 WAL 实现。审查基于本轮分支源码，而不是仅依据旧设计图。

### 11.1 五类入口与真实 Sync 点

| 路径 | 入口/执行函数 | 当前实际 Sync | 当前 boundary 回调位置 | ordinal 设计要求 |
|---|---|---|---|---|
| Legacy/Ticket | `AppendInternal → FlushBatch` | `FlushBatch` 持 `io_mu_` 执行 `file_->Sync()` | 释放 `io_mu_` 后调用 `CommitDurableBoundary` | 在 Sync 前预留 descriptor；在 Sync 成功后、释放全局 Sync 顺序闸门前分配 ordinal 并发布 |
| CAS Leader | `AppendCasLeader/AppendBatch → DrainCas` | `DrainCas` 持 `io_mu_` 执行 `file_->Sync()` | 释放 `io_mu_` 后调用 `CommitDurableBoundary`，随后才完成 CAS nodes | 与 Legacy 共用同一 descriptor/ordinal 协议；一个物理 drain batch 一个 WAL completion，覆盖其中全部 CAS nodes |
| Budget SyncLoop | `SyncLoop → SealActiveSegment` | 对封口后的 `sealed` 文件执行 `sealed->Sync()` | Sync 成功后调用 boundary callback | descriptor 在封口/Sync 前预留；必须与活动文件 Sync 共用顺序闸门 |
| SealActiveSegment | `SealActiveSegment` | 段切换后对旧段执行 Sync；无可用 next 时回退原文件 Sync | sealed Sync 后或回退路径的 `SyncFileInPlace` 中 | 封口操作在取得 Sync 顺序闸门后再交换活动句柄，避免新段 Sync 越过旧段 |
| FinalSync | `StopAndSync → FinalSync → SyncFileInPlace` | `SyncFileInPlace` 对当前活动文件执行 Flush + Sync | Sync 成功后调用 boundary callback | 与前台 Sync/封口 Sync 共用顺序闸门；FinalSync 的 drain 必须先于 worker 停止/join |

注：Budget SyncLoop 与 SealActiveSegment 是调用关系，不是两次独立的持久化事件；FinalSync 通过 SyncFileInPlace 复用原文件内同步路径。段 high-water 的 `CommitSegmentRange` / `publish_segments` 是段文件创建与发布协议，不是普通 WAL durable boundary，必须保持独立且同步完成。

### 11.2 新增 WAL Sync 顺序闸门

仅使用 `io_mu_` 不足以定义所有 Sync 的统一顺序：活动文件 Sync 持有 `io_mu_`，而封口后的旧段 Sync 在句柄交换后于锁外执行。两者可能并发，ordinal 若只在各自路径分配，不能表达跨文件的全局持久化顺序。

建议新增专用 `sync_order_mu_`，只串行化实际的 WAL Sync 及其 ordinal 发布，不串行化 MANIFEST I/O，也不阻止普通 Append/Flush：

1. 所有会执行 WAL Sync 的路径先取得 `sync_order_mu_`。
2. descriptor、token/waiter 容量和队列发布槽必须在取得该锁、进入不可逆 Sync 之前预留；队列满时在锁外背压。
3. 活动文件 Sync 路径采用固定锁序 `sync_order_mu_ → io_mu_`。
4. `SealActiveSegment` 在真正交换 `file_/next_` 前取得 `sync_order_mu_`，再按既有 `mu_ → io_mu_` 顺序交换句柄，随后对 sealed 文件 Sync。这样后段的 Sync 不会先于已封口前段。
5. `SyncFileInPlace`、FinalSync、Legacy FlushBatch、CAS DrainCas 均遵守同一顺序闸门；不得出现持有 `io_mu_` 再等待 `sync_order_mu_` 的反向路径。
6. Sync 成功后，在仍持有 `sync_order_mu_` 时分配单调 ordinal，并把已预留 descriptor 以不分配、不阻塞的方式发布；之后才释放顺序闸门。
7. Sync 失败不分配 ordinal；预留槽以失败状态回收，WAL 继续 sticky-fail。这样不会产生 ordinal 空洞。

这把锁只覆盖 Sync 的串行化区间和极短的 ordinal 发布，不覆盖 MANIFEST callback/worker 等待。其代价是同一 WAL 代际的物理 Sync 串行化；这是建立可证明全序的必要约束，且 WAL 本身仍可与 MANIFEST、DB Apply 并行。实施时必须测量其等待成本，并确保不把 Append I/O 或 MANIFEST I/O 纳入临界区。

### 11.3 descriptor 的预留、编号、发布、完成、回收

推荐采用有界预分配槽池/环形发布队列，而不是 Sync 后 `std::vector::push_back`：

- **Reserve：**每个潜在 durable event 在进入 Sync 顺序闸门前取得一个槽；槽内的 boundary、generation、segment、sequence、状态和 waiter 容器容量均已准备好。
- **Assign：**仅 Sync 成功后，在 `sync_order_mu_` 内执行 ordinal 分配。ordinal 与实际 Sync 顺序一一对应。
- **Publish：**将槽状态以 release 语义发布为 Ready；操作不得分配内存、等待队列空间或调用 MANIFEST。
- **Consume：**MANIFEST worker 只消费下一个期望 ordinal。更高 ordinal 已发布而低 ordinal 尚未发布时等待，不允许跳过。
- **Complete：**MANIFEST 成功/失败写入 descriptor 状态并唤醒所有逻辑 waiter；一个物理 WAL group 的多个逻辑写共享同一 boundary completion。
- **Reclaim：**最后一个 waiter 与 worker 均释放引用后回收槽；代际关闭必须 drain 所有槽和 waiter。

ordinal 只在 Sync 成功后分配，因而不存在“已分配 ordinal、Sync 失败”的常规空洞。仍需用 RAII 处理 Sync 成功后的异常窗口：ordinal 一旦分配，任何后续异常都必须发布 failed/tombstone descriptor，不能让 worker 永久等待该 ordinal。发布操作应设计为 noexcept。

### 11.4 锁序与失败门禁

目标锁序（需要在实现 PR 中通过全局审查确认）：

```text
sync_order_mu_
  -> mu_ (仅段交换/现有组提交状态需要时)
    -> io_mu_
```

禁止：
- 持有 `io_mu_` 等待 `sync_order_mu_`；
- 持有 `sync_order_mu_` 执行 MANIFEST Append/Sync；
- 持有 descriptor queue mutex 执行文件 I/O；
- MANIFEST worker 获取 `memtable_mu_`；
- 队列满时持有 WAL I/O/顺序锁等待消费者。

MANIFEST worker 仍通过 DB 的 `wal_metadata_mu_` 串行化 VersionSet boundary edit 与 Flush/replay-floor/obsolete 提交。descriptor ordinal 解决 WAL durable event 的确定性排序；它不替代 VersionSet 自身的 generation、segment high-water 和 last-sequence 校验。

### 11.5 对五条路径的实施判定

- Legacy/Ticket 与 CAS Leader 可共享同一个 `WalDurableDescriptor` 生产协议；区别只在逻辑 waiter 的收集方式。
- Budget SyncLoop 不应自行创建第二套队列；它通过 SealActiveSegment 生产同类型 descriptor。
- SealActiveSegment 的句柄交换必须纳入 Sync 顺序闸门，否则旧段和新段的 Sync 仍可能逆序。
- FinalSync 必须在关闭 WAL descriptor 准入之前完成最终 descriptor 发布；随后由 DB 侧等待 MANIFEST worker drain，再允许 VersionSet/DB 生命周期结束。
- `CommitSegmentRange` 和 `publish_segments` 仍属于段可用性/高水位门禁，不能异步化或与普通 boundary descriptor 合并。

## 12. 本轮源码审查结论与状态

**源码映射已完成；协议有一项必要修订：新增跨活动文件与封口文件的 `sync_order_mu_`，并把 SealActiveSegment 的句柄交换纳入该顺序闸门。** 单靠在各个 Sync 返回后做 atomic ordinal fetch-add，虽然能产生某种完成顺序，却不能保证旧段边界先于新段边界；因此不足以作为本库的正确性协议。

| 审查项 | 本轮结论 |
|---|---|
| Legacy/Ticket Sync 点 | 已定位：FlushBatch 内 io_mu_ 保护的 Append/Sync |
| CAS Leader Sync 点 | 已定位：DrainCas 内 io_mu_ 保护的 Append/Sync |
| Budget SyncLoop | 已定位：SyncLoop 调用 SealActiveSegment |
| SealActiveSegment | 已定位：句柄交换后 sealed 文件锁外 Sync；必须纳入统一 Sync 顺序闸门 |
| FinalSync | 已定位：FinalSync 调用 SyncFileInPlace |
| descriptor 预留与发布 | 协议已定义，尚未实现 |
| ordinal 全序与锁序 | 已提出 sync_order_mu_ 方案，尚待实现级死锁/竞态审查 |
| completion token 生命周期 | 尚待下一阶段细化 |
| C++ 并发原型、真实测试 | 未运行，不能记为通过 |

本轮只完成源码审查和设计文档更新；没有生产代码或测试代码变更，因此不需要编译、测试或触发 CI。


## 13. Completion token 与 DB 汇合点协议（第三轮审查）

本节结合 `DB::WriteInternalT`、`CompleteSequenceRange` 和当前 WAL 公共接口，确定首版 API 形态与失败语义。

### 13.1 不能把现有 Append 返回值直接改成“只代表 WAL Sync”

当前 WAL 的 `Append/AppendBatch` 在严格同步路径中，返回前不仅完成 WAL Append + Sync，还同步执行 `CommitDurableBoundary`。DB 当前紧接着执行 MemTable Apply，再调用 `CompleteSequenceRange`。因此仅把 callback 改成异步并让原 Append 立即返回，会改变其既有“严格成功”语义，也会使调用方无法判断 MANIFEST 是否完成。

建议采用兼容式双 API，而不是静默改变旧 API：

- 新增内部/扩展接口 `AppendWithCompletion`、`AppendBatchWithCompletion`，返回 WAL append 状态、sequence range 和一个可等待的 durable-boundary token。
- 旧 `Append/AppendBatch` 保持既有语义：内部调用新接口并等待 token，确保现有 WAL 单测、独立使用者和调用契约不被悄悄改变。
- DB 的 `AppendWalEntries` 改用新接口，拿到 token 后先执行 MemTable Apply，再等待 token 的 MANIFEST 结果。
- token 必须拥有稳定共享状态（例如 intrusive/ref-counted completion state 或预分配池槽句柄），不能引用 WAL 栈帧、临时 batch vector 或 CAS queue node 的生命周期。
- token 的等待结果至少区分 `durable`、`failed`、`unknown`、`cancelled/stopped`；MANIFEST Append/Sync 错误或异常都不能映射为成功。

概念返回值：

```cpp
struct WalAppendCompletion {
    Status append_status;
    SequenceRange sequence_range;
    DurableBoundaryToken boundary; // 仅本次确实完成 Sync 且需要严格 boundary 时非空
};
```

这只是接口语义草图；不要求直接采用该名字或把它暴露为稳定公共 ABI。更稳妥的首版是 WAL/DB 内部接口，避免扩大用户可见 API。

### 13.2 物理 group 与逻辑写请求的关联

- Legacy/Ticket：一个 FlushBatch 可能包含多个 Append 调用各自领取的 ticket。该物理批次对应一个 durable token；本批所有等待者共享 token，但每个 DB caller 保留自己的 sequence range。
- CAS Leader：一个 DrainCas 写入并 Sync 的物理批次对应一个 token；该批包含的多个 CasNode（包括 AppendBatch 的连续节点）均绑定该 token。节点不得在 MANIFEST completion 前被回收，除非 token 已独立持有所有必要状态。
- MANIFEST descriptor：一个 descriptor 对应一个已 Sync 的物理 WAL group；首版一个 descriptor 一个 MANIFEST edit。未来合并多个 descriptor 时，Edit completion 必须一次性完成所有被覆盖 token。
- 同一个逻辑请求绝不能只靠 sequence first/last 推断 token 所属关系；token 在入队/批次组装时显式绑定，sequence range 用于验证覆盖范围。

### 13.3 DB 写入线程的顺序

DB 每个写调用保持以下顺序：

```text
预留 DB completion slot + RYW bound
  -> WAL append / sync
  -> 取得 WalDurableToken
  -> MemTable Apply（不发布 completed_seq）
  -> 等待 token 的 MANIFEST durable
  -> CompleteSequenceRange(first, last)
  -> 更新线程 RYW bound / 统计 / 轮转判断
  -> API 返回成功
```

WAL durable 后，DB caller 不需要等待 MANIFEST worker 才能开始 MemTable Apply。多个 caller 可同时 Apply；MANIFEST worker 独立进行 VersionSet boundary edit。最终可见性发布仍由原调用线程在两者均成功后完成。

**写锁生命周期：**当前 `WriteInternalT` 从 WAL Append 前持有 `write_mu_` 共享锁，并一直保护 MemTable 指针、Add 与轮转判断。首版应继续持有该共享锁直到 MANIFEST token 完成和 completion 发布。不能在 Apply 后简单释放它：否则 RotateMemtable 可能把尚未 MANIFEST durable 的数据冻结并 Flush 到 SST，破坏严格提交边界。该选择会让轮转等待 MANIFEST，但并不阻塞其他共享写者；后续若要缩短轮转等待，必须另建可证明的 in-flight commit fence，而不是提前解锁。

### 13.4 completion reservation 的成功与取消

当前 `completion_slots_inflight_` 已在 WAL 分配 sequence 前预约，`CompleteSequenceRange` 负责递减槽并推进连续完成水位。需要将槽操作明确拆成两个互斥终结动作：

1. **Commit(first,last)：**原子地消费一个 reservation，登记区间并按既有规则推进连续完成前缀。
2. **AbortWithoutPublish：**只递减 reservation，不修改 `seq_`、`next_expected_`、`completed_ranges_` 或 `completed_seq_`。

建议把当前局部 `CompletionSlotGuard::Cancel` 提炼为可审查的 DB 内部操作，或增加明确的 `CancelSequenceCompletionReservation`。要求：
- 必须在 `watermark_mu_` 下与新 reservation 互斥；
- 每个 reservation 只能 Commit 或 Abort 一次；
- Commit/Abort 均 noexcept，或其异常行为有明确 fail-closed 兜底；
- MANIFEST 失败、token unknown、Apply 异常都走 AbortWithoutPublish；
- WAL 在 sequence 分配前失败走 AbortWithoutPublish；
- WAL 已分配 sequence 但 Append 失败的既有“消耗失败区间”语义可暂时保留，但必须冻结 DB；它与 MANIFEST 失败不同，不能混用。

MANIFEST 失败后，较高 sequence 的已完成区间即使已经 Apply，也不能越过失败区间发布。实例进入 recovery-required，后续写入拒绝，隐式读/R​​YW 等待通过 sticky failure 退出。重开后以 MANIFEST durable boundary 和 WAL recovery 结果重新构建可见前缀。

### 13.5 Sticky failure 与收尾保护

当前 `memtable_apply_failed_` 已被写入准入、析构最终 Flush、轮转/Flush 保护等路径使用，其实际语义是“当前写路径可能有 WAL 已分配/已持久化但 DB 状态未能安全完成，必须保留活动 WAL 并重开”。MANIFEST 失败和 token unknown 可以复用这一 fail-closed 状态，但应评估改名为更准确的 `write_path_recovery_required_`，或增加统一 helper 以避免某条后台维护路径漏检。

设置顺序必须是：
1. 先 release-store sticky recovery-required；
2. 再 AbortWithoutPublish；
3. 再唤醒 RYW、写入背压、memtable/background 等相关 waiter；
4. 返回失败/unknown。

任何路径都不得先唤醒 waiter，再发布 sticky failure。

### 13.6 预算 Sync 的兼容边界

预算模式中，非显式 Sync 的 Append 当前只要求 Flush 到 OS，并由后台 SyncLoop 在稍后封段/Sync；DB API 不等待掉电持久性。这一现有语义不能因为增加 token 而被意外收紧或改变：

- 严格同步请求（全局严格模式或显式 `sync=true`）必须取得 token，并等待 MANIFEST durable 后才返回成功。
- 预算模式下未要求同步的写请求，仍按当前契约在 WAL Flush + MemTable Apply 后返回；后台 SyncLoop 产生的 descriptor 没有前台逻辑 waiter，但仍须通过同一个 MANIFEST worker/descriptor 协议更新 durable boundary。
- 后台 descriptor 与前台 token 可以共享相同的队列和 ordinal 机制；区别只是 waiter 集合为空。
- 预算模式下显式 Sync 必须保持“返回前 fsync”的强制要求，不能被后台预算降级。

### 13.7 首版实现范围与禁止事项

首版只做：
- 一个 DB 级 MANIFEST worker；
- 一个物理 WAL Sync 对应一个 descriptor / token；
- 一个 descriptor 对应一个 MANIFEST edit；
- DB caller 自己执行 MemTable Apply；
- 最终由 DB caller 汇合 token 与 Apply 状态后调用 CompleteSequenceRange；
- 保留旧 WAL Append API 的同步兼容包装。

首版禁止：
- 多 descriptor 合并 MANIFEST Edit；
- 独立 DB Apply worker pool；
- 把 MANIFEST 失败的序列区间作为“已完成空洞”推进水位；
- 让后台 Flush/Rotate 越过仍未 MANIFEST durable 的严格写入；
- token 持有裸指针指向 CAS node、batch 栈变量或可提前析构的 WAL；
- worker 停止早于 FinalSync descriptor 发布和队列 drain。

### 13.8 当前状态

| 项目 | 结论 |
|---|---|
| WAL 五类 Sync 入口映射 | 已完成 |
| 全局 Sync 顺序闸门 | 设计完成，未实现 |
| descriptor/token 兼容 API | 设计完成，未实现 |
| DB Apply 与 MANIFEST 并行 | 调用顺序明确，未实现 |
| reservation Commit/Abort 拆分 | 语义明确，未实现 |
| 预算模式旧契约 | 已明确保留边界 |
| worker 生命周期、generation fence | 下一轮需继续细化 |
| 真实 C++ 并发/故障测试 | 未运行 |

本轮仍只修改设计文档，没有生产代码或测试代码变更；不需要编译、测试或触发 CI。


## 14. MANIFEST worker 生命周期与 generation fence（第四轮审查）

本节依据当前 DB/WAL 生命周期实现，补齐异步 boundary worker 的所有权、退役屏障和 Flush/Rotate 约束。

### 14.1 Worker 必须是 DB 级单例，而不是 WAL 级线程

当前每个 WAL 对象有自己的预算 SyncLoop；DB 只有一个活动 `wal_`，但轮转时会先创建新 WAL，再在 `write_mu_` 独占区退役旧 WAL。新 WAL 构造期间其预算 SyncLoop 可能已经启动，且它的段预建回调会提交 MANIFEST high-water。

因此 MANIFEST boundary worker 应由 DB::Impl 持有，不能放进 WAL：
- 所有 generation 的 durable descriptor 进入同一 DB 级有界队列。
- worker 使用 DB 级 `wal_metadata_mu_` 和 VersionSet 提交 edit。
- descriptor 自带 generation/segment/size/last_sequence/ordinal，不从当前 `wal_` 指针推断所属代际。
- worker 的寿命覆盖所有 WAL 实例；不能因旧 WAL 退役就销毁。
- 段范围发布 `publish_segments` 首版仍走原同步回调；它不是 durable boundary，且新 WAL 构造阶段可能发生，不能被误投到只接收 durable descriptor 的队列。

**成员声明顺序建议：**在 `DB::Impl` 中先声明 `VersionSet versions_`，再声明 MANIFEST worker，再声明 `std::unique_ptr<WAL> wal_`。C++ 按声明逆序析构，因此 WAL 先析构、worker 后析构、VersionSet 最后析构。这样即使 WAL 析构中的 `StopAndSync/FinalSync` 仍发布最后 descriptor，worker 和 VersionSet 也都存活。不得把 worker 声明在 WAL 之后，否则成员逆序析构会先销毁 worker。

### 14.2 Worker 的状态机和停止协议

建议 DB 级 worker 状态：

```text
Created -> Accepting -> Draining -> Stopped
                  \-> Failed (sticky; still drains/settles all waiters)
```

- **Created：**构造 DB 期间分配固定队列槽、descriptor 池、同步原语；不允许线程启动后再执行可能抛异常的半构造发布。
- **Accepting：**DB 完成 WAL generation 创建及 VersionSet 恢复后启动；接受活动 WAL 和预算 SyncLoop 的 durable descriptor。
- **Draining：**拒绝新 WAL Sync 准入后，接收已在途 Sync 必须发布的 descriptor；队列不再有新的生产者时按 ordinal 顺序消费至水位。
- **Stopped：**所有已发布 descriptor 都已成功或失败结算，所有 token waiter 均被唤醒，线程 join 完成；不得遗留 outstanding descriptor 或悬空 waiter。
- **Failed：**MANIFEST 提交错误、VersionSet commit-state uncertain 或 worker 内部异常时进入粘性失败。worker 不可直接退出并遗留 pending token；必须将所有已发布及后续已预留槽对应的 waiter 以 failed/unknown 结算，并唤醒所有等待方。

停止顺序：
1. DB 停止新写入准入（shutdown/写路径门禁）。
2. 先停止/排空 DB 后台调度器，确保不再有新的 Flush/Rotate/Checkpoint 工作启动。
3. 对当前 WAL 执行 `StopAndSync`；预算 SyncLoop join，FinalSync 发布最后一个 descriptor。
4. 等待 DB worker 的所有 descriptor（包括 FinalSync 的 ordinal）处理完成。
5. worker 进入 Draining，拒绝新 descriptor，消费到队尾并 join。
6. 最后才允许 VersionSet、MANIFEST 文件句柄和 DB::Impl 释放。

当前 DB 析构先 join `bg_`、关闭 scheduler，再执行最终 Flush/Compaction；其后 WAL 在 Impl 成员析构阶段才析构。新设计应保留“WAL 晚于 VersionSet 析构”的现有不变量，并增加 worker 的成员顺序/显式 drain。析构中任何提前 return（只读、目录被删除、recovery-required、MANIFEST uncertain）都不能跳过 worker drain；推荐用 Impl 的 RAII shutdown guard 或一个 noexcept `ShutdownDurabilityPipeline()` 在所有析构出口执行收尾。若当前 WAL 仍存在，guard 负责 StopAndSync + worker drain；已停止时操作幂等。

### 14.3 Generation fence：FinalSync 后必须等 MANIFEST

现有 `RetireGeneration` 顺序为：
- 关闭 writer admission；
- 等待 admission count、CAS writer、leader、pending/ticket 队列排空；
- 设置 `stopped_`；
- `StopAndSync()`，其内部 join budget SyncLoop 并执行 `FinalSync()`；
- 校验 replacement；
- 返回给 DB，DB 才切换活动 WAL 指针。

异步 boundary 下必须变为：

```text
Close old-generation writer admission
  -> drain all old-generation WAL writers
  -> StopAndSync / FinalSync
  -> publish final durable descriptor (if a new durable prefix exists)
  -> capture final_ordinal for old generation
  -> WaitGenerationFence(old_generation, final_ordinal)
  -> validate replacement and return retirement success
  -> DB switches wal_ / mutable memtable under existing exclusive fence
```

`WaitGenerationFence` 不能只等待队列为空，因为队列可能在检查瞬间被另一个合法生产者追加；它必须等待指定 generation 的 final ordinal 已被 worker 完成，并验证该 generation 不存在 reserved/published/in-flight descriptor。generation fence 结果携带 MANIFEST failure；失败时 RetireGeneration fail-closed，DB 不得发布新 WAL/MemTable 切换。

**关键边界：**新 WAL 在旧 WAL 退役前已经创建，并且 generation `kCreate` 已同步提交 MANIFEST；预算模式下新 WAL 的段预建线程也可能提交 segment high-water。允许这些“空段/高水位”编辑先于旧 WAL 最终 boundary，因为它们是独立的 generation metadata；但新 WAL 不得接受用户数据写入，直到旧代际 final boundary fence 成功。新 WAL 的 durable descriptor 不能越过旧代际的 final fence；按当前轮转协议，它在切换前不应产生非空 durable boundary。

### 14.4 Flush / Rotate / replay-floor 的互斥规则

当前 WAL boundary 回调通过 `wal_metadata_mu_` 与 Flush 的 replay-floor/obsolete edit 串行化；Flush 发布 SST 的顺序包含 `memtable_mu_ -> wal_metadata_mu_`。新 worker 必须保留这条元数据序列化边界。

必须建立以下规则：

1. **Strict Write：**严格写的 DB caller 在 MANIFEST token 完成前不调用 `CompleteSequenceRange`，也不释放其写路径共享保护。这样 RotateMemtable 的 `write_mu_` 独占端无法越过尚未确认的写入。
2. **Budget Write：**未要求严格 Sync 的写继续按原预算契约返回；后台 Sync descriptor 可异步提交，但 generation retire/Flush replay-floor 不得删除它仍可能需要的 WAL。
3. **Flush：**只有 immutable 所属 WAL 的必要 durable boundary 已完成，且 Flush 的 SST/VersionEdit/replay-floor 提交成功后，才可把该 generation 标记 obsolete 并清理文件。Flush worker 不能等待某个持有 `memtable_mu_` 的线程，而该线程又同步等待 MANIFEST worker；必须禁止这种反向等待。
4. **Rotate：**旧 WAL 的 final generation fence 成功之前，不能替换 `wal_`/mutable memtable。RetireGeneration 在持 `write_mu_` 独占区等待 fence 是安全的前提是 MANIFEST worker 不获取 `write_mu_`、`memtable_mu_` 或 `flush_mu_`。
5. **Replay floor：**replay-floor、WAL obsolete、durable boundary 均通过同一 `wal_metadata_mu_` 串行化；worker 对已 obsolete generation 的迟到 descriptor 必须失败，不能重新创建/复活其 durable boundary。
6. **Checkpoint：**检查点捕获 MANIFEST 与 WAL generation/segment 清单前，必须等待或持有现有 checkpoint gate，确保其捕获的 MANIFEST snapshot 与每个 WAL durable boundary 处于同一个已确认前缀；不能直接复制 worker 尚未提交的 descriptor。
7. **Close/Destructor：**若写路径已 recovery-required，跳过最终 Flush/Compaction 的既有行为必须保留，但仍要停止 WAL、发布/结算 FinalSync descriptor，并 drain worker；MANIFEST uncertain 时 worker 应以 failed 状态唤醒 waiters，不得继续提交新 edit。

### 14.5 必须新增的失败状态传播

目前 `memtable_apply_failed_` 主要表示 WAL 已分配/写入而 MemTable 只应用了前缀，析构和 Rotate 据此保留 WAL。MANIFEST 异步化后，失败不再只发生在前台 Append 调用栈：
- 后台预算 SyncLoop 的 descriptor 可能没有前台 waiter；
- worker 可能在某个 DB caller Apply 期间失败；
- worker 可能在 WAL FinalSync/RetireGeneration fence 等待期间失败。

因此 DB 需要统一的粘性 `write_path_recovery_required_`（可以先复用现有 atomic，但语义文档必须扩展），由 worker 在任何 boundary commit 失败时 release-store。随后唤醒：
- `ryw_cv_`；
- `memtable_cv_`；
- `background_cv_`；
- worker descriptor/token CV；
- WAL RetireGeneration 等待者。

所有前台 token wait、后台 Flush/Rotate/Checkpoint、最终析构路径都必须检查该状态。不能仅把失败写进 WAL 的 `last_error_`：异步 worker 并不安全地持有/回调一个可能已经退役的 WAL 对象。

### 14.6 发现的关键死锁禁区

worker 只允许获取 `wal_metadata_mu_`，随后调用 VersionSet；不得获取 `memtable_mu_`、`write_mu_`、`flush_mu_`、`rotate_mu_` 或等待 DB 前台线程。

原因：严格写 caller 会持有 `write_mu_` 共享锁等待 token；Rotate 持有 `rotate_mu_` 并等待 `write_mu_` 独占；如果 MANIFEST worker 反过来等待任何由 Rotate/Flush 持有的锁，就形成闭环。Flush 还有 `memtable_mu_ -> wal_metadata_mu_` 的既定顺序，worker 不可先拿 metadata 锁再尝试获取 memtable 锁。

WAL 侧也要审查现有 `segment_prepare_mu_ → io_mu_ / mu_`、`SealActiveSegment` 的 `mu_ → io_mu_` 及 FinalSync 的 `io_mu_` 路径。上一轮提出的 `sync_order_mu_` 不能简单加在函数入口：若 Seal 持有 `mu_` 再等待 sync-order，而 FlushBatch 持 sync-order 再等待 `io_mu_`，其它路径可能形成环。实现前必须先绘制所有锁持有关系，优先把“取得顺序票/预留槽”与“获取现有 WAL 锁”拆成不会逆序嵌套的阶段；必要时采用单独的 Sync coordinator/ticket，而不是新增一把被任意路径嵌套获取的普通 mutex。

### 14.7 本轮审查结论

| 项目 | 结论 |
|---|---|
| DB 级 worker 所有权 | 已确定；必须跨 WAL generation |
| 成员声明/析构顺序 | 已确定：VersionSet → worker → WAL 声明 |
| worker drain/stop 状态机 | 已定义 |
| FinalSync → generation fence | 已定义；RetireGeneration 必须等待 final ordinal |
| Rotate/Flush/replay-floor 互斥 | 已定义 |
| 后台预算 Sync 失败传播 | 已发现并定义统一 recovery-required 需求 |
| sync_order_mu_ 直接加锁方案 | **暂不批准**；需先完成完整锁图与无环证明 |
| 实现与真实测试 | 未开始 |

本轮仅完成源码审查与设计文档更新；没有生产代码或测试代码变更，不需要编译、测试或触发 CI。


## 15. 完整锁依赖图与有界 descriptor 协议（第五轮源码核对）

本节以当前 HEAD `8d1041b8ae12e4ca882cf782b811c739e146b0fe` 的实际代码为准，修订第 11 节中“普通 `sync_order_mu_`”方案。源码核对确认：`SealActiveSegment` 的 sealed-file Sync 在 `mu_/io_mu_` 释放后执行，因此单纯以 `io_mu_` 包围全部 Sync 的假设不成立；同时不能在锁持有期间等待 descriptor 队列容量。

### 15.1 当前锁依赖边

| 锁 / 顺序 | 源码位置与用途 | 允许的嵌套/约束 |
|---|---|---|
| WAL `mu_ -> io_mu_` | `SealActiveSegment` 封口时保护 `file_/next_` 交换 | 当前明确存在；不能反向引入 `io_mu_ -> mu_` 的嵌套 |
| WAL `segment_prepare_mu_ -> io_mu_` | `PrepareNextSegment` 串行预建段、读取/更新段池 | 预建期间持有 prepare 锁；元数据回调可能在 prepare 锁仍持有时进入 DB 元数据层 |
| WAL `segment_prepare_mu_ -> wal_metadata_mu_` | `PrepareNextSegment -> CommitSegmentRange -> publish_segments callback` | callback 在 prepare 流程内同步完成；boundary worker 不得获取 prepare 锁 |
| WAL `io_mu_ -> physical Sync` | `FlushBatch`、CAS `DrainCas`、`SyncFileInPlace` | 活动文件的 Append/Flush/Sync 和句柄快照受此锁保护；释放后才调用 boundary callback |
| WAL `mu_ -> io_mu_ -> sealed handle swap` | `SealActiveSegment` | 交换后释放两锁，随后对独立 sealed handle 执行 Sync；这次 Sync 不持 `io_mu_` |
| DB `rotate_mu_ -> write_mu_(exclusive)` | 异步轮转串行化与写路径冻结 | 持有 rotate 锁等待写者退出；worker 不得获取 rotate/write 锁 |
| DB `write_mu_(exclusive) -> memtable_mu_` | Rotate 的 mutable/WAL 指针替换 | 轮转切换阶段；worker 不得等待 memtable 锁 |
| DB `flush_mu_ -> memtable_mu_ -> wal_metadata_mu_ -> VersionSet` | Flush 提交、immutable 出队与 SuperVersion 发布 | 其中 `memtable_mu_ -> wal_metadata_mu_` 是必须保留的顺序 |
| DB `wal_metadata_mu_ -> VersionSet` | durable boundary、segment range、generation 创建及 replay-floor 编辑 | boundary worker 只允许走此元数据入口，不得反向请求 DB 写/flush/rotate 锁 |
| DB `watermark_mu_` | completion reservation 与连续完成水位 | 与 `write_mu_`/`memtable_mu_` 独立；不得在持有 WAL/metadata 锁时调用会等待该锁的 DB waiter 操作 |

**重要区别：**`PrepareNextSegment` 的 `segment_prepare_mu_` 会跨过同步的 segment-range callback；而 durable-boundary callback 发生在 WAL `mu_/io_mu_` 释放之后。MANIFEST worker 不能复用 segment preparation 路径，也不能持有队列锁调用 VersionSet。

### 15.2 新方案：两阶段 slot reservation + I/O 线性化 ordinal

第 11.2 节的普通嵌套 `sync_order_mu_` 方案不予采用。新的方案不增加一把覆盖所有 WAL 路径的嵌套 mutex：

**阶段 1：Reserve slot（不持任何 WAL 内部锁）**

- DB 级 coordinator 预分配固定容量 descriptor/token 槽池，首版容量建议 256；容量是背压阈值，不是并发写入上限。
- 每个可能执行 durable Sync 的物理 group/封口事件，在获取 `mu_`、`io_mu_` 或 `segment_prepare_mu_` 之前取得一个槽。
- 队列满时只允许在 coordinator 自己的容量等待条件变量上等待；此时不得持有 WAL 锁、`wal_metadata_mu_`、`memtable_mu_` 或 `write_mu_` 的独占端。
- 预算模式未触发 Sync 的普通 Append 不预留 durable descriptor；后台 SyncLoop 在决定封口前预留。
- 若随后发现没有实际 Sync（空段、状态改变、Flush 失败等），释放未编号槽，不产生 ordinal。

**阶段 2：Assign ordinal（在现有 I/O 线性化点内）**

ordinal 由 DB 级共享 coordinator 单调分配，覆盖不同 WAL generation。分配点必须处于决定物理 WAL 前缀/句柄归属的现有保护区内：

| Sync 入口 | ordinal 分配点 |
|---|---|
| Legacy/Ticket `FlushBatch` | 持有 `io_mu_`，确认当前活动文件及本次 Sync 范围后、调用 `file_->Sync()` 前 |
| CAS Leader `DrainCas` | 持有 `io_mu_`，确认本次物理 batch 的文件与 sequence 边界后、调用 `file_->Sync()` 前 |
| `SyncFileInPlace/FinalSync` | 持有 `io_mu_`，捕获文件/size/last_sequence 后、调用 `file_->Sync()` 前 |
| `SealActiveSegment` | 已按既有 `mu_ -> io_mu_` 取得两锁，Flush 成功并确定 sealed segment 后、交换活动句柄前分配；随后释放锁并 Sync sealed handle |

封口事件在句柄交换的线性化点先取得 ordinal。即使 sealed handle 的物理 Sync 稍后才结束，后续新段 Sync 也只能取得更大的 ordinal。worker 按这个定义的 WAL 前缀顺序提交 MANIFEST，不按 callback 到达或 Sync 完成的调度顺序提交。

**不能在持有 WAL 锁时等待 slot。**因此 slot 必须在进入上述锁区之前预留。ordinal 分配本身必须是无分配、无等待、noexcept 的短操作（例如 coordinator 原子序号）；不得在该位置执行队列扩容、内存分配或 MANIFEST I/O。

### 15.3 Descriptor 状态机与异常窗口

每个固定槽只承载一个物理 WAL durable event；首版不合并多个 descriptor：

```text
Free
  -> Reserved (has slot, no ordinal)
  -> Ordered (ordinal assigned, Sync in progress)
  -> Ready (Sync succeeded and boundary captured)
  -> Processing
  -> Settled
  -> Free
```

失败分支：

- `Reserved -> Free`：Sync 前失败、确认不需要 Sync 或未取得 ordinal；不产生序号空洞。
- `Ordered -> Ready(Failed/Tombstone)`：Sync 失败、抛异常，或 ordinal 分配后任意步骤失败；必须发布失败 tombstone，不能让 worker 永久等待缺失 ordinal。
- MANIFEST worker 一旦失败，先 release-store DB recovery-required，再将当前及后续已编号 descriptor 结算为 failed/unknown 并唤醒 waiter；不再继续提交更高 ordinal。
- 任意槽只能被一个终结路径回收一次；token 对槽使用稳定引用/代数校验句柄，不能指向 WAL 栈帧或 CAS node。
- descriptor 只保存固定大小 boundary 元数据与 token state。逻辑写者各自持有共享 token，不在 descriptor 内动态增长 waiter vector。

### 15.4 有界队列实现约束

首版采用固定 256 个预分配槽，worker 以 `next_expected_ordinal` 消费。槽分配顺序不等于 ordinal 分配顺序，因此不能直接把“slot reserve FIFO”当作 durable 顺序。worker 在固定槽表中定位下一个 ordinal（容量小且固定，允许先用有界扫描；后续测量确认需要再优化为无分配有序索引）。

- `Reserved` 槽也计入容量，避免 Sync 后无槽可发布。
- worker 处理 descriptor 时先在队列互斥区标记/摘取，再释放队列锁；之后才获取 `wal_metadata_mu_` 并调用 VersionSet。
- worker 释放槽后通知容量等待者；容量等待者醒来必须重新检查 worker 状态与槽位。
- 队列满产生自然背压：严格写在 WAL Sync 前等待槽位；预算 SyncLoop 在封口 Sync 前等待槽位，允许活动文件继续接收预算写入，但不能无限积累 MANIFEST descriptor。
- 不允许队列满时丢弃 boundary、同步退化为在 WAL 锁内执行 MANIFEST，或分配无界备用 vector。
- 256 是首版工程上限，后续必须通过最大并发写者、MANIFEST 延迟、预算 Sync 周期和轮转压测验证；若需要调整容量，只改变固定池容量，不改变协议。

### 15.5 无环证明（worker 方向）

worker 的唯一 DB 锁路径为：

```text
descriptor queue lock (摘取后释放)
  -> wal_metadata_mu_
  -> VersionSet internal commit
  -> release wal_metadata_mu_
  -> settle token / release slot
```

worker 不获取 WAL `mu_`/`io_mu_`/`segment_prepare_mu_`、DB `write_mu_`/`rotate_mu_`/`flush_mu_`/`memtable_mu_`/`watermark_mu_`。因此：

- Flush 可以持有 `memtable_mu_` 等待 `wal_metadata_mu_`；worker 不会反向等待 `memtable_mu_`。
- Rotate 可以持有 `rotate_mu_` 并等待 `write_mu_` 独占；严格写者持共享锁等待 token 时，worker 不需要 write/rotate 锁即可提交并唤醒它。
- `PrepareNextSegment` 可以持有 `segment_prepare_mu_` 同步提交 segment high-water；worker 不获取该锁。
- worker 不在持有队列锁时等待 metadata 锁，容量生产者也不在持有 WAL 锁时等待队列槽。

这证明了新增 worker 方向不引入上述锁环。VersionSet 内部锁仍需在实施时结合 `version_set.cpp` 具体实现做一次调用层核验；本节不声称完成了 VersionSet 所有内部锁的静态证明。

### 15.6 当前实现门禁更新

| 项目 | 结论 |
|---|---|
| 当前分支 HEAD | 已核验：`8d1041b8ae12e4ca882cf782b811c739e146b0fe` |
| WAL 锁嵌套 | 已核验：`SealActiveSegment` 有 `mu_ -> io_mu_`；`PrepareNextSegment` 有 `segment_prepare_mu_ -> io_mu_` |
| sealed-file Sync 锁外执行 | 已核验；普通 `sync_order_mu_` 嵌套方案撤销 |
| DB Flush 元数据锁序 | 已核验：`memtable_mu_ -> wal_metadata_mu_ -> VersionSet` |
| 新增 worker 无环方向 | 已完成设计级证明；VersionSet 内部锁仍待代码核验 |
| descriptor 有界容量 | 首版 256 个固定槽，需压测验证容量与背压 |
| slot reserve / ordinal assign 分离 | 已确定，未实现 |
| Sync 异常 tombstone | 已确定，未实现 |
| 生产代码/真实并发测试 | 尚未开始 |

本节只更新设计与源码审查记录；未修改生产代码或测试代码，不需要编译、测试或触发 CI。


## 16. 写者等待 MANIFEST 时的 memtable 锁释放要求（第六轮锁审查）

本节补充第 15 节 worker 无环证明中遗漏的**调用者侧持锁等待**。即使 MANIFEST worker 自身从不获取 `memtable_mu_`，也不能据此推导整个等待关系无环：等待 worker 的前台写者可能仍持有该锁。

### 16.1 已确认的真实锁环

当前 `WriteInternalT` 的非线程安全 MemTable 分支，在持有 `memtable_mu_` 时执行 Add，并在该作用域内调用 `CompleteSequenceRange`。当前 Flush 提交路径明确持有：

```text
memtable_mu_
  -> wal_metadata_mu_
  -> VersionSet::LogAndApply (VersionSet::mu_)
```

对应源码位置：
- `src/db.cpp` 的串行 Flush 提交（约 3597–3612 行）。
- 多线程 Flush 的 `commit_one`（约 3839–3851 行）。
- 并行提交路径（约 3987–3999 行）。

如果未来将 MANIFEST durable wait 放在非线程安全 MemTable 的 Add 锁作用域内，会形成：

```text
writer: holds memtable_mu_ -> waits for manifest worker
worker: waits for wal_metadata_mu_
flush:  holds wal_metadata_mu_ -> waits for memtable_mu_
```

这是实际可达的三方死锁环，不能由“worker 不获取 memtable_mu_”这一条规则排除。

### 16.2 必须采用的写路径阶段顺序

严格写的慢路径必须重排为：

```text
reserve completion slot
  -> WAL Append / Sync
  -> MemTable Apply (if non-thread-safe, hold memtable_mu_)
  -> release memtable_mu_
  -> wait for MANIFEST durable boundary (if this WAL prefix was synced)
  -> CompleteSequenceRange / publish completed_seq_
  -> publish RYW bound and write statistics
  -> release write_mu_ shared lock
```

约束：

1. **绝不在持有 `memtable_mu_` 时等待 MANIFEST token/watermark。**
2. `CompleteSequenceRange` 必须移到 MemTable Apply 锁作用域之外、MANIFEST wait 成功之后。它只获取 `watermark_mu_`，不需要与 MemTable Add 原子持锁。
3. 等待 MANIFEST 时仍持有 `write_mu_` 共享锁，防止 Rotate 替换 mutable MemTable/WAL；worker 不获取该锁，因此不会形成反向依赖。
4. 若 MANIFEST 失败或状态不确定：先 release-store write-path recovery-required，唤醒所有相关 waiter；调用 completion reservation 的 `AbortWithoutPublish`（仅递减 `completion_slots_inflight_`，不改 `seq_`、`next_expected_`、`completed_ranges_` 或 `completed_seq_`）；不更新 RYW bound，不触发 Flush/Rotate。
5. 快速线程安全 MemTable 分支本来不持 `memtable_mu_`，也统一使用上述“Apply → durable wait → Complete”顺序，避免两条写路径产生不同可见性契约。

### 16.3 reservation abort 与现有实现的关系

当前局部 `CompletionSlotGuard::Cancel()` 已实现“只递减预约槽、不发布序列区间”的原语，但目前主要用于序列号尚未分配的失败路径。异步 MANIFEST 失败路径必须在 sticky recovery 状态发布后调用该原语；不能调用 `CompleteSequenceRange` 消耗该区间，因为那会推进连续完成水位并允许读者观察一个没有 MANIFEST durable 证明的写入。

实施时建议把该操作明确命名为 `AbortWithoutPublish()`，并加入确定性测试断言：
- reservation 计数减一且只减一次；
- `seq_`、`next_expected_`、`completed_ranges_`、`completed_seq_` 均保持不变；
- RYW bound 不推进；
- 已在等待 RYW/水位的线程因 sticky recovery 状态被唤醒并返回错误；
- Flush/Rotate 不会固化或清理失败批次对应的 WAL。

### 16.4 锁审查结论修订

| 项目 | 修订后结论 |
|---|---|
| worker 不获取 `memtable_mu_` | 必须保持 |
| writer 等待 MANIFEST 时持有 `memtable_mu_` | 明确禁止 |
| MemTable Apply 锁作用域 | 仅覆盖 Add/Apply；durable wait 和 completion 发布移出该作用域 |
| `write_mu_` shared | 严格写等待期间继续持有，保护 mutable/WAL 生命周期 |
| Flush 的 `memtable_mu_ -> wal_metadata_mu_` | 保留现有顺序；worker 只获取 metadata，不反向请求 memtable |
| Completion abort | MANIFEST 失败时仅取消预约，不推进任何可见水位 |

本节是进入生产实现前的强制门禁。此前第 15.5 节的无环证明应按本节补充理解：它只证明 worker 锁方向无反向依赖；前台写者必须在等待 worker 前释放所有 Flush 可能持有并反向等待的锁。
