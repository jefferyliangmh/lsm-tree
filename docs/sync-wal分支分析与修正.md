# perf/sync-wal 分支分析与修正（fsync=true 专项）

分析日期：2026-12-05。分支基点：40bf2d0（master，B 阶段 + C0 正确性修复），共 7 个提交（c6464c1..80ccf0a），无分叉、可直接快进归并。远程已重新 fetch 核实（origin/perf/sync-wal == 80ccf0a）。

## 一、分支做了什么

1. **预算刷盘（budget fsync）**：`sync_wal=true` 且 `wal_sync_interval_us`/`wal_bytes_per_sync` 非 0 时，写者只把字节排空进内核即返回；后台线程按时间/字节把当前 WAL 段「封口」（seal）并 fsync，新追加写入下一段。fsync 不再与追加抢同一文件句柄。
2. **分段 WAL**：`WAL-<代际>_<段号>.log` 命名；恢复按（代际,段号）排序重放；时间点恢复停点精确到段；旧代际清理兼容段名。
3. **段池预建**：一次预建最多 8 个空段、目录只 SyncDir 一次，封口时从句柄池取，避免每个刷盘窗口都建文件+同步目录。
4. **严格路径聚批**：`wal_group_commit_us`（默认 200µs）——多写者且本批真要 fsync 时 leader 短暂放锁等跟随者，合并成一次 fsync。
5. **WAL 预分配**：Windows `FileAllocationInfo` / Linux `FALLOC_FL_KEEP_SIZE`，不改逻辑长度，降低 fsync 的盘区分配元数据成本；失败自动降级不致命。
6. **IntraL0**：L0 ≥ max(2×trigger,4) 时先合并「最新」一批仍留 L0（输出文件号更新，读序新→旧不被破坏，正确）；带字节估算守卫（输出数不少于输入就不做）+ 失败一次后禁用的退避。
7. **slowdown 门槛**：immutable 队列到 slowdown 阈值不再每 Put 睡 1ms，须 L0 也堆过门槛才睡，且随 L0 深度 1→5ms 渐进；stop 档不变。

## 二、fsync=true 实现是否合理、先进有效

**总体判断：方向正确，与 RocksDB 的成熟做法同构，属于先进有效的设计**：

- 「写者不等 fsync、后台按窗口刷盘」对应 RocksDB `wal_bytes_per_sync` + 手动/周期 WAL flush 的思路；掉电窗口显式可配、进程崩溃不丢已确认写（返回前已排空进内核），语义标注诚实。
- 「封口换段」让 FlushFileBuffers 作用在不再追加的旧文件上，消除 Windows 上 fsync 与 WriteFile 抢同一句柄的串行化——这是 Windows 写路径的真实瓶颈，处理手法正确。
- 段池预建 + 目录同步摊销、预分配降低 fsync 元数据成本，都是磁盘层面的有效优化。
- 严格模式（预算全 0）语义未动：每批返回前 Sync，组提交摊薄 fsync，聚批窗口进一步合并并发写。
- 锁序一致（mu_ → io_mu_，落盘在两锁外），句柄替换在 mu_ 内完成，无「WAL not open」竞态（分支自带 race 用例守护）。
- 恢复/清理/检查点/只读路径对段名的适配完整：重放按序、幂等过滤用 manifest_sequence、孤儿清理只认 SST、检查点 Flush 后空占位仍成立、PIT 停点含段号。

**但存在 3 处不合理设计，已修正（见下）**。

## 三、发现的问题与修正

### P1（正确性缺陷）：预算模式静默降级显式按批 fsync
- 现象：`FlushBatch` 判定 `(sync_ || batch_sync) && !budget_mode_`——开预算后 `WriteOptions.sync=true` 的批也只 Flush 不 Sync，违反 B.2「显式 sync 返回前落盘」契约（test_write_options 的 OR 语义在预算模式下失守）。预算应只放宽**全局默认**口径，不能削弱调用方显式要求。
- 修正：判定改为 `batch_sync || (sync_ && !budget_mode_)`；显式 sync 批无条件返回前 Sync，并在 io_mu_ 内清零 unsynced_bytes_（Sync 已覆盖整文件，避免后台空封口）。
- 守护：test_write_options 新增 case7（预算+显式 sync，Sync 故障必须被本批消耗）、case8（预算默认写零 fsync、关闭后可恢复）。

### P2（低效设计）：固定睡满聚批窗口
- 现象：`MaybeGather` 一次 `sleep_for(group_commit_us)`，稀疏并发下每个 leader 白付全额 200µs。
- 修正：按 1µs 片轮询票号，连续 2 片（≈2µs）无新增即提前带队（队列停增即止），上限仍为配置值。高并发聚批效果不变。与 C 阶段笔记 C1「leader 自适应聚批（队列停增即止）」条目对齐，窗口上限沿用分支默认 200µs（是否收紧到 10µs 由 C1 实测决定）。

### P3（边角数据安全）：预建段用截断式打开
- 现象：`PrepareNextSegment` 用 `NewWritableFile`（CREATE_ALWAYS 截断）。段名由代际+段号唯一决定，崩溃残留的同名段可能含已确认记录，截断会静默清掉。
- 修正：改 `NewAppendableFile`（OPEN_ALWAYS 不截断）。残留完整记录重开时按序重放；尾部半写由 tolerate 恢复截断。
- 守护：test_sync_budget 新增「预建段不截断崩溃残留」用例。

### P4（集成缺陷，回归测试暴露）：DB 层把全局口径 OR 进按批参数
- 现象：`Put/Delete/Write` 传 `wo.sync || opt_.sync_wal` 给 WAL。预算模式下 WAL 收到的 batch_sync 恒为 true，P1 修正后变成「每批都强制 Sync」——预算完全失效且故障注入被误消耗（新增 case8 首跑即抓住）。
- 修正：DB 只传显式要求 `wo.sync`；全局口径由 WAL 构造参数 `sync_` 承载，落盘判定在 WAL 内合成。非预算模式 OR 语义逐字节不变（case1-6 全绿守护）。
- 教训：持久化口径的「显式 vs 默认」必须在整条调用链上保持可区分，任何一层提前 OR 都会让下游策略失效。

### 测试自身的两处修正（与分支功能无关）
- test_lsm「SuperVersion deferred release」：读线程未首次调度前主线程可能已跑完 100 轮安装，reads==0 是调度产物。修正：等首次读取发生后再开始安装竞争。
- test_l0_slowdown：2.5s 绝对时长门槛受本机 flush/轮转/stop 等待影响（分支未改 stop 路径，实测 slowdowns=0 语义正确）。改为分支自己声明的语义判定：L0 未过门槛期间 write_slowdowns 必须为 0；时长仅打印观测。

### 次要观察（不改，记录备查）
- `bytes_per_sync` 唤醒原先只在时间片边界评估——已顺手让提交侧 notify 即时生效（每次 Flush 后唤醒评估，谓词把关，无空转）。
- 严格模式 fsync 在 io_mu_ 内执行：预算模式的封口 fsync 已移到锁外，严格模式逐批 Sync 期间会短暂挡住后台封口——影响仅限混合场景，保持现状。
- WAL 析构 FinalSync 失败仅记 last_error_（对象将亡，无人可报）；DB 正常关闭路径经 Reset 显式 Sync 并上抛，语义可接受。

## 四、验证与归并

- 构建：MSVC Release（build-msvc，Ninja）。
- 回归：ctest 16 项（原 13 + 分支新增 sync_budget/intra_l0/l0_slowdown）+ 本次新增守护用例。
- 性能：C0.3 基线重测（bench_external_compare 500000 500000 8 200000 5 轮中位）与终验按 C 阶段笔记口径执行；读不退步硬门槛。
- 归并：修正提交在 perf/sync-wal 上，验证通过后 merge 进 master（用户已授权）。