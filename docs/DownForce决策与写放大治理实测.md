# DownForce 决策 + compaction 写放大治理 + 慢态根因（实测记录）

日期：2026-12-05。方法：先代码分析→观测埋点→统一口径实测→数据决策。
所有测试前强制清理同类残留实例（用户约束），统一口径交错执行。

## 1. DownForce 决策：**不做**（数据否决）

DownForce（ICPP 2025）通过临时允许层内重叠实现跨层流水线归并，解决
"相邻层任务共享文件→无法并行"的线程失衡。本库对应约束是 C.1 的
`intersects` 文件集不相交守卫（compaction.cpp）。

新增纯观测计数（`Stats.compaction_conflict_candidates/blocked`，
LeveledPolicy/HybridPolicy 埋点），统一口径 6 组×3 轮实测：

| 组 | 候选数 | 拦截数 | 拦截率 |
|---|---|---|---|
| base / par4（并行4） | 0 | 0 | — |
| hybrid | 2-4/轮 | 0 | 0% |
| smallbase（L1=16MiB，22-26 候选/轮） | 22-26 | **0** | **0%** |

**结论**：本库工作负载下跨层文件冲突拦截率为 0——C.1 并行收益有限
（+3%）的原因不是文件冲突，而是**根本没有足够多的超容量层任务可并行**
（256MiB L1 容量下数据集中在 L0/L1，深层常年不超标）。DownForce 要拆的
墙在实测中不存在，重构无收益空间。观测计数保留作长期诊断。

## 2. 写放大分层分解（新增 `compaction_output_by_level/tasks_by_level`）

统一口径（8线程×20万×100B，bench_mt 同款覆盖参数）写阶段实测：

| 组 | 写阶段 ops/s（3轮） | compact_out | WA 特征 |
|---|---|---|---|
| base（leveled） | 263k/118k/77k | 192/171/100MB | L1 重写为主（484MB 级） |
| par4 | 277k/… | 120-… | L0 intra 占比升高 |
| tiered | 100k/60k/（r3 同慢态） | 119-127MB | **逐层全量晋升 L1→L6 每层 177MB**，总量反而更高 |
| hybrid | 135k/138k/135k | 98-151MB | 年轻层 tiered，L2 起 leveled |
| bigmem（16MiB） | 174k/171k/156k | **31-95MB** | flush 94→32 次，L0 产出大降 |
| smallbase（L1=16MiB） | 135k×3 | 92-144MB | L0 intra 23 次/轮， churn 加剧 |

**结论**：
- tiered 在本负载（键域 10 万、值 100B、总量 ~170MB）**不降反升**——
  整层晋升把同一份数据在 L1..L6 反复重写；leveled 的 L1 大容量反而
  让多数归并停在浅层。不改默认策略。
- **大 memtable 是降 WA 的最有效杠杆**（compact_out 降至 1/3-1/6，
  flush 频率降 3-4×），与前期 3× 吞吐结论互证。
- smallbase 证明浅层容量过小会诱发 intra-L0 churn，维持 256MiB 基准口径。

## 3. 慢态根因：**瞬时 I/O 抖动 × stop=4 背压放大**（非设备持续衰减）

- 设备裸写探测（`lsm_bench_slow_state`，2GiB 连续持久写）：
  174-278MB/s，后半程/前半程=1.15，**无 SLC 缓存耗尽台阶**；
  但 64MiB 粒度 Sync 耗时 178-280ms 波动明显。
- 库基准 8 轮交错采样：7 轮快态 264-329k ops/s（stops 40-120，
  max≤100ms），1 轮慢态 72k（**stops=274，max=189ms**，L0 峰值 72）。
  慢轮 capacity 等待绝对值 51.7µs/op vs 快轮 9-14µs/op。
- 归因链：瞬时设备/系统抖动 → flush/compaction 变慢 → immutable 队列
  触顶（stop=4）→ 写者批量阻塞 → 吞吐跌 4×。设备本身无持续衰减，
  慢态是**背压链条对抖动的放大**。

缓解验证（stop 阈值 8/16 × 大 memtable 组合，5 轮交错，`sr_*`）：

| 组 | 各轮 ops/s | 中位 | p99 |
|---|---|---|---|
| base（stop4+4MiB） | 310/296/326/319/320k | 319k | 41-78µs |
| stop8 | 309/304/295/294/310k | 304k | 35-64µs |
| stop16 | 298/315/272/300/325k | 300k | 41-93µs |
| **bigmem（16MiB）** | 485/437/454/453/266k | **453k（+42%）** | **27-42µs** |
| combo（stop8+16MiB） | 410/448/406/443/438k | 438k | 38-52µs |

**结论**：放宽 stop 阈值无收益（中位反降 3-6%，队列加深不解决消化
速度）；**大 memtable 单独 +42% 且 p99 降约 40%**——flush 频率降 4×
直接减少背压触发，是慢态的正确缓解。combo 不优于 bigmem 单独。

关键发现：库默认 memtable 已是 16MiB/100000 条（前期调优成果），
**bench_mt 的 4MiB/35000 覆盖是早期遗留口径**——bigmem 收益实质是
"回归库默认"。

库默认口径验证（`ld_*`，5 轮交错）：

| 组 | 各轮 ops/s | 中位 | stops |
|---|---|---|---|
| benchovr（4MiB/35000） | 301/301/309/259/321k | 301k | — |
| libdflt（16MiB/100000，stop4） | 453/410/**131**/390/396k | 396k | 慢轮 287 |
| **libdflt8（16MiB+stop8）** | 404/408/398/366/394k | **398k** | **0-24，无慢轮** |

stop=4 的慢轮（131k）stops=287、max=110ms；stop=8 五轮 stops 0-24、
immutable_peak≤8，**抖动被队列深度吸收，不再放大成停写**。

**落地决策：`immutable_stop_threshold` 默认 4→8**（options.h，附实测
依据注释）。小 memtable 下 8 与 4 打平（sr 矩阵），无副作用；内存
代价上界 +4×memtable_bytes（默认 +64MiB）。序列化动态读值无需改。
全量回归 16/16 绿（ctest_stop8.txt）。

长稳观察（16MiB+stop8，180s×4线程×20%读，soak_stop8.txt）：
errors=0、live_bad=0、reopen_bad=0、句柄平稳（179→179）；
RSS 前半 303→后半 385MiB 判 GROWING——采样呈 190-465MiB 振荡
（块缓存 512MiB 上限内填充 + 分配器抖动），imm/peak 全程 ≤5、
fq/cq 0/1 无积压。**300s 复测 PASS**（soak_stop8_300.txt）：
前半 392.6→后半 406.7MiB（+3.6%）判 OK，确认 180s 的 GROWING 是
缓存填充期而非泄漏；errors=0 live_bad=0 reopen_bad=0 handles=OK。

## 4. 工程备注

- 观测埋点均为纯计数（relaxed 原子），不参与调度，不影响磁盘格式。
- 测试前强制 taskkill 同类实例（含脚本进程树），避免残留进程争抢
  磁盘污染口径；本轮曾发现 kill 单实例后脚本循环仍在拉起新实例，
  须按进程树终止。