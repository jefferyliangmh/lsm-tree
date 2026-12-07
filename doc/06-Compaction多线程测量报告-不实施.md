# Compaction 多线程默认开启：测量报告（不实施）

> 测量时间：2026-12-07
> 结论：**不实施**。实测确认 compaction_threads 调整不带来稳定收益，写 p99 瓶颈是 WAL 组提交排队，不是 compaction。

---

## 一、A/B 测量（compaction_threads 1 vs 2 vs 4）

负载：8 线程 × 200000 ops/thread × 64B × sync_wal=false × 3 轮取中位

| compaction_threads | 写吞吐 | 写 p99 | 读吞吐 | 读 p99 | 混合吞吐 | 混合 p99 |
|---|---|---|---|---|---|---|
| 1（当前默认） | 325k | 119µs | 1740k | 23µs | 1102k | 15µs |
| 2 | 337k (+3.7%) | 120µs | 1589k (-8.7%) | 23µs | 974k (-11.6%) | 14µs |
| 4 | 326k (-0.3%) | 122µs | 1840k (+5.7%) | 18µs | 980k (-11.1%) | 17µs |

**结论**：写吞吐在噪声范围内波动（±4%），写 p99 几乎不变（119-122µs）。混合吞吐反而退化 11%。**无稳定收益**。

---

## 二、写路径分段耗时诊断（决定性证据）

`lsm_bench_mt diagnostics=1` 输出：

```
[WRITE-PATH] avg ns/op:
  capacity=99 (0.4%)
  write_lock=92 (0.3%)
  WAL=25102 (94.3%)       ← WAL 占 94.3%
  memtable_lock=0 (0.0%)
  memtable_add=1247 (4.7%)
  rotation=68 (0.3%)

[WAL-DETAIL] avg ns/op:
  mutex=4637              ← WAL mutex 持有
  queue=11078             ← 等待 leader 排队（多线程争用主源）
  append_io=116           ← 实际 I/O（非常快）
  sync=0                  ← async sync（后台刷盘）
  batches=919537 records=1600000 avg_batch=1.74
```

**关键发现**：
1. WAL 占写路径耗时的 **94.3%**，compaction 不是瓶颈
2. WAL 内部：`queue=11078ns`（等待 leader 排队）是最大开销，`append_io=116ns`（实际 I/O）非常快
3. 写 p99=120µs 的主因是多线程 WAL 组提交的排队等待，不是 compaction 背压

---

## 三、结论

**compaction 多线程默认开启不实施**。原因：
1. A/B 实测无稳定收益（写吞吐 ±4% 噪声，混合吞吐退化 11%）
2. 写路径诊断证明瓶颈在 WAL 组提交排队（94.3%），不在 compaction
3. 写 p99 几乎不随 compaction_threads 变化（119-122µs）

**真正的优化方向**：改进 WAL 组提交的排队效率——这是 Pipelined Write 的目标。但当前 `avg_batch=1.74` 说明组提交聚合度很低（每批平均不到 2 条），而 `queue=11078ns` 说明写者排队等待时间远大于实际处理时间。

可能的优化：
- 增大组提交窗口（`group_commit_us`）提高批量聚合度
- 或实施 Pipelined Write（WAL append 与 memtable insert 流水化）

但需先测量确认这些优化能真正降低 `queue` 耗时再实施。
