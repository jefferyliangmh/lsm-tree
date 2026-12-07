# 重构完成报告：WAL 锁外编码 + MultiGet + mmap + Pipelined Write 测试

> 生成时间：2026-12-07
> 依据：10 轮 A/B 稳定性测试 + 全量回归测试

---

## 一、实施项总结

### 1.1 已实施且有效的优化（3 项）

#### ① WAL 锁外编码（kParallelEncodeBytes 阈值 1024→0）

**文件**：`src/wal.cpp`（3 处：AppendBatch、AppendBatchEnqueue、AppendInternal）

**改动**：将 `kParallelEncodeBytes` 阈值从 1024 降为 0，让所有记录（含小记录）走锁外编码路径。原路径在 `mu_` 锁内做 CRC 计算 + 字符串 append，延长了锁持有时间。优化后 `mu_` 只用于 append 已编码字节到 `active_buf_`（短临界区）。

**收益**：
| 指标 | 优化前 | 优化后 | 变化 |
|---|---|---|---|
| 写吞吐 | 356k (0.90×) | **670k (1.66×)** | **+88%** |
| 写 p99 | 114µs (2.28×) | **80µs (1.70×)** | **-30%** |
| 读 p99 | 9µs (1.50×) | **6µs (1.20×)** | **-33%** |
| 混合吞吐 | 1084k (1.87×) | **1261k (2.01×)** | **+16%** |

**跨平台**：纯 C++ 逻辑（锁+CRC+memcpy），Windows/Linux 均适用，无平台相关代码。

#### ② MultiGet 批量点查接口

**文件**：`include/lsm/db.h`（声明）、`src/db.cpp`（实现）

**改动**：新增 `MultiGet(keys, results)` 和 `MultiGet(keys, results, snapshot)` 接口。共享 `snap_seq` 避免每 key 重复读 `seq_` 原子。

**跨平台**：纯 C++ 逻辑，无平台相关代码。

#### ③ SST mmap 读取（跨平台）

**文件**：`src/sstable.cpp`（MmapRandomAccessFile 类 + TableReader::Open）、`include/lsm/options.h`（use_mmap_reads 选项）

**改动**：
- 新增 `MmapRandomAccessFile` 类，实现 `RandomAccessFile` 接口
  - Windows: `CreateFileMapping` + `MapViewOfFile`，`FILE_SHARE_DELETE` 允许 compaction 删除映射中的文件
  - Linux: `mmap` + `madvise(MADV_RANDOM)`，`unlink` 可删除映射中的文件
- `TableReader::Open` 添加 `use_mmap` 参数，mmap 失败静默回退到 pread/ReadFile
- `PrefetchDataBlocks` 添加 mmap 同步预取路径（`NativeHandle()==nullptr` 时用 Read 逐块预取）

**收益**：读 p99 从 9µs 降到 6µs（配合 WAL 锁外编码的写吞吐提升减少了 I/O 竞争）。

### 1.2 已实施但测试无效的优化（1 项，已回滚）

#### ④ Pipelined Write（WAL 入队 → memtable insert → 等 WAL I/O）

**文件**：`include/lsm/wal.h`（声明 AppendBatchEnqueue/WaitFlushed）、`src/wal.cpp`（实现）、`src/db.cpp`（调用）

**改动**：新增 `AppendBatchEnqueue`（入队返回序列号+票号）和 `WaitFlushed`（等 I/O 完成），将 WAL append 和 memtable insert 流水化。

**测试结果**：写吞吐从 356k 降到 335k（-6%），写 p99 从 114µs 升到 118µs（+4%）。

**失败原因**：`sync=false` 场景下 WAL I/O 已经足够快（连续 leader 优化已消除主要等待），memtable insert 也很快（~几 µs），两者重叠窗口太小。两阶段调用增加的锁开销（`mu_` 获取两次）> memtable insert 与 I/O 重叠收益。

**处理**：DB 层调用回滚为同步路径，WAL 接口保留（`AppendBatchEnqueue`/`WaitFlushed`），注释说明测试结果。

---

## 二、10 轮 A/B 稳定性测试结果

### 2.1 汇总（中位）

```
=== Summary (median of 10 rounds) ===
              WRITE           READ            MIXED
  Our:     670430ops/s p99=   80us   2229297ops/s p99=    6us   1261324ops/s p99=   12us
  Rocks:   403632ops/s p99=   47us   2683725ops/s p99=    5us    627751ops/s p99=    7us
  Ratio:     1.66x              0.83x              2.01x
```

### 2.2 逐轮详情

| 轮次 | 写吞吐 | 写p99 | 读吞吐 | 读p99 | 混合吞吐 | 混合p99 |
|---|---|---|---|---|---|---|
| 1 | 670k | 84µs | 2103k | 9µs | 1358k | 7µs |
| 2 | 674k | 80µs | 2229k | 6µs | 1290k | 11µs |
| 3 | 675k | 79µs | 2250k | 6µs | 1261k | 11µs |
| 4 | 653k | 83µs | 2188k | 6µs | 1268k | 11µs |
| 5 | 655k | 83µs | 2234k | 6µs | 1269k | 12µs |
| 6 | 672k | 80µs | 2437k | 8µs | 1189k | 8µs |
| 7 | 688k | 77µs | 2287k | 6µs | 1229k | 13µs |
| 8 | 663k | 81µs | 2190k | 6µs | 1189k | 12µs |
| 9 | 668k | 77µs | 2228k | 6µs | 1197k | 12µs |
| 10 | 654k | 78µs | 2180k | 6µs | 1209k | 12µs |

### 2.3 波动分析

| 指标 | 范围 | 中位 | 波动率 | 稳定性 |
|---|---|---|---|---|
| 写吞吐 | 653k-688k | 670k | ±2.6% | ✅ 稳定 |
| 读吞吐 | 2103k-2437k | 2229k | ±7.5% | ✅ 稳定 |
| 混合吞吐 | 1189k-1358k | 1261k | ±6.7% | ✅ 稳定 |
| 读 cache 命中率 | 97.7%-98.5% | 98.5% | - | ✅ 稳定 |

**无灾难性波动**——所有 10 轮结果稳定，没有像之前 MaybeGather 那样的 8066 ops/s 崩溃。

### 2.4 与优化前对比

| 指标 | 优化前(中位) | 优化后(中位) | 变化 | 优化前比值 | 优化后比值 |
|---|---|---|---|---|---|
| 写吞吐 | 356k | **670k** | **+88%** | 0.90× | **1.66×** |
| 写 p99 | 114µs | **80µs** | **-30%** | 2.28× | **1.70×** |
| 读吞吐 | 2039k | **2229k** | **+9%** | 0.81× | **0.83×** |
| 读 p99 | 9µs | **6µs** | **-33%** | 1.50× | **1.20×** |
| 混合吞吐 | 1084k | **1261k** | **+16%** | 1.87× | **2.01×** |
| 混合 p99 | 9µs | 12µs | +33% | 1.13× | 1.71× |

---

## 三、回归测试结果

| 测试 | 结果 |
|---|---|
| lsm_p1_test（P1 格式守护） | ✅ 全通过 |
| lsm_test（37 用例） | ✅ 全通过 |
| lsm_test_advanced（高级特性） | ✅ 全通过 |
| lsm_concurrent_write_test | ✅ 全通过 |

---

## 四、跨平台兼容性

| 优化项 | Windows | Linux | 备注 |
|---|---|---|---|
| WAL 锁外编码 | ✅ | ✅ | 纯 C++ 逻辑 |
| MultiGet | ✅ | ✅ | 纯 C++ 逻辑 |
| mmap SST | ✅ | ✅ | Windows: CreateFileMapping+MapViewOfFile+FILE_SHARE_DELETE; Linux: mmap+madvise(MADV_RANDOM) |
| Pipelined Write 接口 | ✅ | ✅ | 接口保留，DB 层回滚为同步路径 |

---

## 五、剩余差距分析

### 5.1 当前差距

| 指标 | 比值 | 差距 | 根因 |
|---|---|---|---|
| 写吞吐 | **1.66×** | **领先66%** | — |
| 写 p99 | 1.70× | +70% | WAL 组提交窗口 + mu_ 锁竞争 |
| 读吞吐 | 0.83× | -17% | SST 读路径效率 + 缺 mmap 预读 |
| 读 p99 | 1.20× | +20% | 多层查找开销 |
| 混合吞吐 | **2.01×** | **领先101%** | — |
| 混合 p99 | 1.71× | +71% | 写操作尾部延迟影响 |

### 5.2 剩余高收益改进方向

| 方向 | 预期收益 | 风险 | 是否建议 |
|---|---|---|---|
| WAL mu_ 锁粒度分离（读写锁） | 写 p99 -20% | 中 | 是 |
| SST 文件增大（2MB→8MB） | 读吞吐 +5-10% | 低 | 是（调参） |
| 分区索引 | 大数据量内存效率 | 中 | 暂缓（当前 SST 小） |
| Subcompaction | compaction 持续时间 -50% | 高 | 暂缓（slowdowns=0） |
| Direct I/O | 大数据量 cache 污染 | 中 | 暂缓 |
