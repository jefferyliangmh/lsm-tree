# C 阶段终验对比（五轮中位）

- 日期：2026-12-05；终验代码：21dca91（master，C0.3 基线 c916efb + C2..C5）
- 口径：lsm_bench_external 500000 500000 8 200000 5（WAL sync=off）
- 原始输出：bench_external_c5_win.txt（终验）/ bench_external_c03_win.txt（基线）

| 阶段 | C0.3 基线中位 | C 阶段终验中位 | 变化 |
|---|---|---|---|
| WRITE（单线程写） | 102587 | 116484 | +13.5% |
| READ-H（命中读） | 239807 | 328194 | +36.9% |
| READ-M（未命中读） | 2090612 | 2188966 | +4.7% |
| MIXED（读写混合） | 120994 | 165451 | +36.7% |
| MT-WRITE（8 线程写） | 87638 | 97574 | +11.3% |
| MT-READ（8 线程读） | 376402 | 394799 | +4.9% |

单位 ops/s。

## 判定
- **读不退步硬门槛：通过**——READ-H/READ-M/MT-READ 三项中位全部上升，无退步。
- 写吞吐（单线程 +13.5% / 8 线程 +11.3%）与混合负载（+36.7%）同步提升。
- 主要收益来源：C4 预取独立缓冲（compaction 不再挤占点查热块，命中读 +36.9%）、
  C3 trivial move（无重叠单文件下沉免数据重写）、C2 backlog 谓词等待（减少无谓睡眠）。

## 配套验证
- 全量回归：ctest 16/16 绿（MSVC Release，含 C2..C5 新增守护用例）。
- soak 60s：PASS，errors=0，live_bad=0，reopen_bad=0，rss/handles 趋势 OK；
  write_ops/s=54573（C0 基线 55,617 的 98%，正常波动），reads=3175936。
  报告：soak_c5_win_60.txt。

## 结论
C 阶段重构（C0.3 基线 + C1 随分支归并 + C2..C5）全部完成，性能达标、读无退步，
无需回退。perf/sync-wal 分支已修正并快进归并 master。