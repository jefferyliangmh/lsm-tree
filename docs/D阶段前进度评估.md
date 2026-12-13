# D 阶段前进度评估（对照《生产化重构计划-下一阶段》）

日期：2026-12-05。代码基线：master e5b8dad + 工作区写性能优化改动（默认值调优，回归 16/16 绿）。

> 本文是 2026-12-05 的历史进度快照。其“GetReadView 去锁 / 缓存 CLOCK / LTO 未做”仅描述当日状态；GetReadView 后于 2026-12-10 落地每实例 hazard-pointer + 引用计数实现，不能把本文该行当作当前代码状态。
核对方式：逐项 grep 源码符号 + 验收文档 + ctest 实跑。

## 一、已完成（有验收依据）

| 计划项 | 状态 | 证据 |
|---|---|---|
| A.1 Git 仓库 | ✅ | 本地 master + perf/sync-wal 分支，提交链完整 |
| A.2 CI | ✅ | .github/workflows/ci.yml + 首批验收报告 §A.2 |
| A.3 Linux 基线 | ✅ | baseline/p2-linux/基线报告.md + 三基准五轮 + io_uring 探测 |
| A.4 Sanitizer | ✅ | 2026-11-30 云端实跑 ASan/UBSan/TSan 三份干净（首批验收报告） |
| A.5 崩溃矩阵 | ✅ | lsm_crash_test 进 ctest，8 模式全过（本轮实跑再次确认） |
| A.6 install/export | ✅ | CMakeLists install(TARGETS/EXPORT) + lsm::lsm 别名 |
| A.7 soak 框架 | ✅ | lsm_soak + Linux soak1h 档；Windows 60s 档例行 |
| B.1 WAL 恢复策略 | ✅ | WalRecoveryMode 三模式 + options_json + 专项测试 |
| B.2 WriteOptions 按批 sync | ✅ | Put/Delete/Write 重载 + test_write_options 8 用例（含预算模式守护） |
| B.3 快照 + 多版本保留 | ✅ | GetSnapshot/ReleaseSnapshot + B3 实施笔记 + test_snapshot |
| B.4 Checkpoint | ✅ | CreateCheckpoint + 硬链接/复制回退 + B4 实施笔记 + test_checkpoint |
| B.5 MANIFEST 修复选项 | ✅ | ManifestRecoveryMode kStrict/kTruncateTail |
| B.6 只读打开 | ✅ | OpenReadOnly + test_read_only |
| C 阶段（C阶段实施笔记口径） | ✅ | C0 正确性 + C1 WAL 聚批 + C2 谓词/三计时 + C3 tag6/最老N/trivial move + C4 预取独立缓冲/退避 + C5 短窗口/WAL 上限；终验读无退步 |
| perf/sync-wal 分支归并 | ✅ | 4 处 fsync 修正 + 快进合并（docs/sync-wal分支分析与修正.md） |

## 二、遗漏项（计划有、代码无——D 阶段前应知悉）

按对"写性能逼近物理上限"目标的影响排序：

| 计划项 | 现状（本轮源码核实） | 对写性能的影响 |
|---|---|---|
| **C.1 多任务并行 compaction** | ✅ 本轮已实现（max_parallel_compactions，默认 1 可回退）：策略返回文件集互不相交多任务，Prepare 持锁/Run 锁外并行/Commit 串行；守护测试 2 项。统一口径 A/B：4MiB 下 t1p1=245.9k / t4p4=254.3k（+3.4%，方差内）；小 memtable L0 压力场景另测 | **高**——L0 消化天花板；默认 16MiB 下收益不显著故默认关，L0 压力场景待确证 |
| **C.2 后台 I/O 限速器** | ❌ 全库无 RateLimiter 符号 | 中——compaction 与前台写抢盘，尾延迟不可控；本机 fsync p50≈2.3ms 下尤其明显 |
| **C.3 pending compaction bytes** | ❌ Stats 无该字段 | 低（纯观测）——但缺写停预警指标，D.4 依赖它 |
| **C.5 块压缩** | ❌ trailer 压缩字节恒 0，无 LZ4/Zstd | 中——写放大直接受损（SA 1.63），压缩底层可减 compaction I/O 量 |
| **C.6 DB 级迭代器** | ❌ 无 DB::NewIterator（仅内部迭代器） | 低（功能面，不影响写） |
| C.4 渐进写速 | 部分——C2 已做谓词等待+按 L0 深度 1→5ms 渐进；未按 backlog 比例连续调节 | 低（实验项） |
| D.1 日志接口 / D.2 GetProperty / D.3 后台错误回调 | ❌ 均无符号（错误走 Status+stderr） | D 阶段本体，尚未开始（符合"进入 D 阶段前"的时点） |
| 1.4 遗留：WAL 双缓冲流水线 | ❌ 未做（计划明确"除非 WAL mutex 等待回升否则不做"） | 当前 mutex 等待 ~1µs/op，不构成瓶颈，维持不做 |
| 1.4 遗留：GetReadView 去锁 / 缓存 CLOCK / LTO | **本文基准日 2026-12-05 未做；GetReadView 于 2026-12-10 完成**，缓存 CLOCK / LTO 仍未做 | GetReadView 当前已是 hazard + 引用计数热路径；缓存/LTO 仍按 profile 决定 |

**结论**：A/B 两阶段全部完成；C 阶段完成了"C阶段实施笔记"口径的优化，但**原计划 C.1/C.2/C.3/C.5/C.6 五项未做**。其中 C.1（并行 compaction）是写性能继续逼近物理上限的最大结构性杠杆，C.2/C.3 是配套治理，C.5 减写放大，C.6 与写无关可后置。D 阶段（可观测）尚未开始，符合当前时点。

## 三、写性能现状（本轮实测确认）

- 物理参照（bench_disk_raw，baseline/p2-batch1/disk_raw_win.txt）：缓冲顺序写峰值 **276.4 MB/s**（1MiB 块）；fsync 极贵（4K+fsync p50=2322µs）→ sync_wal=true 严格每批落盘被物理钉死在数百~数千 ops/s，非代码缺陷。
- 库默认（本轮调优后：memtable 16MiB/100k 条、spin 12µs、就地编码、64KiB 写缓冲、无锁背压、异步轮转）：8 线程写五轮 **286k~373k ops/s（中位 ~298k）**，较调优前默认 ~97k 提升 **~3×**。
- 关键杠杆实测：64KiB 写缓冲 89k→293k（3.3×）；大 memtable 97k→350k（3.6×）；两者叠加 + 调度修复（后台主动探测压实需求，修 L0 失控堆积）达 ~300k。
- 剩余瓶颈（mt_final_win.txt 诊断）：WAL 阶段占 87%（其中 queue 66µs/op 主要是 8 线程对 ~10µs I/O 批次的固有排队，avg_batch≈1.45）；capacity 等待 6.8%（16MiB 下 L0 仍偶发堆积——指向 C.1）。
- 长稳注意：64MiB memtable + 并行 flush 组合在 60s 大值 soak 出现 RSS 增长/句柄趋势告警（soak_f1/f2/16m FAIL），故默认取 16MiB + 串行 flush 保稳健；该资源趋势需在 C.1 落地后复测归因。

## 三点五、长稳资源增长（本轮实测发现，需进入 D 阶段前知悉）

**现象（确证）**：默认配置 240s 长稳（4 写线程 + 1 读、100000 键、vmin64/vmax256）
RSS 543→754MiB 持续增长、句柄 244→322 单调增长，判 FAIL；但数据正确性 0 错
（live_bad=0 reopen_bad=0 errors=0）。60s 短窗口 PASS（soak_c5/writeopt），
180s 曾 PASS（内存爬升后回落），240s 暴露持续增长——是时间累积效应。

**归因（实测数据支撑）**：240s 内 flushes=950 但 compactions 仅 32，L0 文件累积
未被及时消化 → SST reader 句柄与元数据随文件数累积。根因是**单线程 compaction
吞吐天花板**（与写性能瓶颈同源），非内存泄漏 bug。并行 compaction（C.1）统一口径
实测可降 L0 峰值 28%，但默认未开启。

**结论**：这是计划 C.1（并行 compaction）/C.2（后台 I/O 限速）要解决的结构性问题，
属资源治理范畴。当前默认配置短稳正确、长稳资源趋势需改进。建议 D 阶段前优先落地
C.1 默认启用评估 + C.3 pending bytes 观测，以长稳资源趋势为验收指标。

## 四、建议（进入 D 阶段前）

1. **C.1 并行 compaction**（最高优先，独立成轮）：解除 L0 消化天花板，允许写吞吐继续上探；须 in-flight 文件占用标记 + MANIFEST 提交串行不变 + 崩溃矩阵覆盖。
2. **C.3 pending bytes**（低风险先行）：为 C.1 与写停预警提供观测。
3. **C.2 限速器**：C.1 落地后防 compaction 打满盘。
4. C.5 压缩、C.6 迭代器可与 D 阶段并行或后置（不影响写目标）。
5. 默认值调优改动（工作区）已回归全绿，随本报告一并提交留档。