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
