# 本机 A/B 基准测量结果：本库 vs RocksDB v9.11.2

> 测量时间：2026-12-07
> 环境：Windows 10.0.26300, VS 2026 (MSVC 19.52), x64 Release
> 工具：lsm_bench_ab.exe（同负载同口径，5 轮取中位）
> 负载：8 线程 × 200000 ops/thread × 64B value × sync_wal=false

---

## 实测结果（5 轮取中位）

### 汇总

| 维度 | 本库 | RocksDB | 比值(本库/RocksDB) | 本库 p99 | RocksDB p99 |
|---|---|---|---|---|---|
| **写** | 326,567 ops/s | 401,110 ops/s | **0.81×** | 120µs | 47µs |
| **读** | 879,089 ops/s | 2,397,244 ops/s | **0.37×** | 113µs | 5µs |
| **混合** | 657,818 ops/s | 624,088 ops/s | **1.05×** | 175µs | 7µs |

### 逐轮数据

| 轮次 | 本库写 | RocksDB写 | 本库读 | RocksDB读 | 本库混合 | RocksDB混合 |
|---|---|---|---|---|---|---|
| 1 | 353k | 413k | 839k | 2397k | 904k | 676k |
| 2 | 329k | 416k | 938k | 2355k | 644k | 624k |
| 3 | 327k | 401k | 879k | 2569k | 575k | 476k |
| 4 | 258k | 398k | 875k | 2760k | 661k | 627k |
| 5 | 287k | 392k | 905k | 2171k | 658k | 615k |

---

## 关键发现

### 1. 写吞吐：本库 0.81× RocksDB（差距 19%）

比此前预估的 5-8× 差距**大幅缩小**。原因：
- 此前 `lsm_bench_mt` 的 364k ops/s 是含 50 万基线预写的混合口径
- A/B 基准是纯并发写 8×200k=160 万键，口径更干净
- 本库写吞吐 327k vs RocksDB 401k，差距仅 19%

**但 p99 延迟差距大**：本库 120µs vs RocksDB 47µs（2.55×）。本库写延迟尾部更长。

### 2. 读吞吐：本库 0.37× RocksDB（差距 2.7×）

**这是最大差距**。本库读 879k vs RocksDB 2397k。原因分析：
- 本库 L0 文件互相重叠时线性扫描，RocksDB 有 file-level bloom 并发检查
- 本库无 MultiGet 批量点查优化
- 本库 block cache 无索引/过滤器块缓存分离
- **p99 差距巨大**：本库 113µs vs RocksDB 5µs（22.6×）

### 3. 混合吞吐：本库 1.05× RocksDB（**略优**）

本库混合 658k vs RocksDB 624k，**本库略胜 5%**。这是本库写路径优化（WAL 组提交 + spin/atomic::wait + 就地编码 + 64KiB 写缓冲）的体现。

但 p99 仍有差距：本库 175µs vs RocksDB 7µs。

### 4. 延迟尾部是本库的核心短板

所有场景下本库 p99 都远高于 RocksDB：
- 写 p99：120µs vs 47µs（2.55×）
- 读 p99：113µs vs 5µs（22.6×）
- 混合 p99：175µs vs 7µs（25×）

**根因**：compaction 默认单线程导致背压（slowdowns/stop），引发写延迟尖峰；读路径 L0 线性扫描导致读延迟尖峰。

---

## 对阶段一计划的修正

基于实测数据，阶段一优先级需要调整：

### 原计划 vs 修正

| 改进项 | 原优先级 | 修正优先级 | 修正理由 |
|---|---|---|---|
| Compaction 多线程默认 | P0 | **P0（保持）** | 写 p99 120µs 的主因是背压 |
| Subcompaction | P0 | **P1（降级）** | 写吞吐差距仅 19%，不是主要瓶颈 |
| Pipelined Write | P1 | **P2（降级）** | 写吞吐已接近 RocksDB，收益有限 |
| **读路径优化** | 未列入 | **P0（新增）** | 读吞吐差距 2.7×，是最大短板 |

### 新增 P0 项：读路径优化

基于读吞吐 0.37× 的实测差距，读路径优化应提升为 P0：

1. **L0 并发 Bloom 检查**：L0 文件互相重叠时，并行检查所有文件的 Bloom（而非线性逐个）
2. **block cache 索引/过滤器分离**：bloom block 和 index block 进 cache（非常驻内存）
3. **MultiGet 批量点查**：一次获取多个 key，共享 SuperVersion

---

## 小规模验证数据（4线程×5万ops×1轮）

| 维度 | 本库 | RocksDB | 比值 |
|---|---|---|---|
| 写 | 1,025k ops/s | 275k ops/s | **3.73×** |
| 读 | 3,221k ops/s | 3,358k ops/s | 0.96× |
| 混合 | 1,857k ops/s | 512k ops/s | **3.63×** |

小规模下本库写和混合大幅领先（3.7×），但数据量增大后优势消失。原因：
- RocksDB 小数据量时 compaction 未启动，开销在 Options 初始化
- 数据量增大后本库 compaction 单线程瓶颈显现

---

## 测量程序

- 源码：`benchmarks/bench_ab_rocksdb.cpp`
- 编译：`lsm_bench_ab.exe`（链接本库 lsm.lib + RocksDB rocksdb.lib）
- 用法：`lsm_bench_ab [threads=8] [keys/thread=200000] [value_size=64] [sync=0] [rounds=5] [root_dir]`
