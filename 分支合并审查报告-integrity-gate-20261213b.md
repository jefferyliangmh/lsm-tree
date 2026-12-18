# lsm-tree correctness/integrity-gate-20261213b 分支合并审查报告

审查日期：2026-12-16（Asia/Shanghai）；修订：2026-12-18
审查对象：分支 `correctness/integrity-gate-20261213b`
对比基线：`master`（fd14bc012359b157b5461a36977422b2d6923af7）
执行约束：《事务规则.txt》（靠前优先）

## 修订（2026-12-18，覆盖上一节对远程 CI 与「P0 已全部关闭」的表述）

上一节写于 `a12c94a` 之前的修订，其中「Run 1266 的后继尚未全绿、不能把远程 CI 写成已通过」**只对当时的树成立**。现已核验：GitHub Actions [Run 50184467946](https://github.com/jefferyliangmh/lsm-tree/actions/runs/50184467946)（`headSha=a12c94a7b4ba60c0ce71d0c5ad66eee1d814ec19`）`completed/success`，作业 `linux-gcc`、`linux-tsan`、`windows-msvc` 均为 success。该结论**不能**外推到 `a12c94a` 之后的提交。

`a12c94a` 之后仍有必须修的正确性问题，已在本提交修掉，并有对应测试或语法证据：

1. **无 CURRENT 的非空遗留 WAL。** 普通 `Open` 会先 `VersionSet::Recover` → `WriteSnapshotLocked` 写出空 `CURRENT`/`MANIFEST`，然后构造期才 fail-closed。目录从「只有 `wal.log`」变成「空库 + 残留 WAL」。现仅当**规范名且 `GetFileSize > 0`** 时拒写：可写打开返回含 “legacy WAL” 的 Corruption；只读打开零写入返回 OK，由构造期在内存中重放。规范名与 `db.cpp` 的 `ParseWalName` 相同（`wal.log`，或无前导零的 `WAL-<代际>[_<段号>].log`）。空的规范 WAL 仍初始化快照（manifest case35/37 的占位文件）。畸形别名（`WAL-01.log`、`WAL-1_01.log`）不在此短路，构造期仍抛 `malformed WAL segment filename`（wal case21）。`GetFileSize` 的真实错误原样返回，不当成空文件。`tests/test_manifest_recovery.cpp` case39 增加「拒开后无 CURRENT/MANIFEST、只读抢救不写元数据」。
2. **io_uring 错误路径留下未提交 SQE。** `Submit` 失败时先把 `sqe_tail` 拉回 `*ktail` 再排空已提交 CQE，避免下一次 `io_uring_submit` 对已释放缓冲做 DMA。本沙箱没有系统 liburing，ctest 二进制不包含这条路径；仅用 `/tmp/liburing` 头文件做过 `-DHAS_LIBURING=1` 语法检查。**没有运行时证据。**
3. **CAS 编码失败在 `Link` 之前构造 `Status::IOError(std::string)`。** 二次 `bad_alloc` 会在节点链上之前抛出，`DrainAll` 可能空转。粘性错误改为不分配的 `Status(Code::kIOError)`，且仍在 `Link` 之前写入。
4. **预算同步线程的测试注入失败可能被 `stop` 抢走。** `SyncLoop` 若在进入 `wait` 之前看到 `stop_sync_`，会直接退出而不消费 `fail_sync_loop_for_testing_`，`StopAndSync` 返回 OK，轮转把旧 WAL 最终 Sync 当成成功。并行 ctest 下 wal case32 曾因此失败一次（单独重跑 10/10 通过）。循环结束后再消费一次注入标志。这是测试钩子与停止的竞态，不是另一条生产 I/O 错误路径。

本沙箱 GCC 12.2 / 无 liburing / **删除构建目录后** Release 重编译，`ctest --parallel 2` **27/27 通过**（约 8s，临时文件系统）。推送后的 [Run 50190606483](https://github.com/jefferyliangmh/lsm-tree/actions/runs/50190606483)（`headSha=1368a2e332a486e64aa2a805a2600bbc53d1bb55`）`completed/success`：`linux-gcc`、`linux-tsan`、`windows-msvc` 均为 success。io_uring 路径仍无运行时测试（该作业同样没有系统 liburing 时会回退 pread；本结论不把 io_uring 写成已在 CI 里执行）。

**仍不声称「所有库行为正确性问题都已解决」。** 有意保留、且本轮不改的边界：进程 `_Exit` 不等于掉电；打开时 SST 序列号检查是抽样（全量是 `VerifyIntegrity`）；SST 身份是文件号+大小，不是 unique-id（用户否决本轮改格式）；无反向迭代器；macOS `F_FULLFSYNC` 未在 CI 验证；Windows 目录 flush 不是 POSIX 目录 fsync；ASan/UBSan 未进 CI；删除后崩溃可能复活文件，恢复容忍孤儿（PL-D6）；冻结水位上其他线程仍可见空洞以下前缀且不报错（`TestFrozenRywBarrierFailClosed` 的契约）；检查点父目录 `SyncDir` 失败会删掉已发布目录以便重试（checkpoint case13）。compaction 中 `bad_alloc` 留下未登记的进行中 SST，由下次 Recover 当孤儿清理、文件号不复用，本轮不单独立项。

**合并判断（本修订）**：用户已裁决的口径没有改。`1368a2e` 的三平台 CI（Run 50190606483）已全绿；本提交相对 `a12c94a` 修的是拒开副作用与三条错误路径。本修订不合并 master。本文件这一小段是在 CI 结果出来之后补上的，读者以 Actions 上该 run 的 `headSha` 为准，不要把更晚的纯文档提交自动说成同一份证据。

## 修订（2026-12-17，覆盖下文 §1 / §8 的合并结论）

下文主体是 2026-12-16 对 `af939bf` 的只读审查，行号与「HEAD = af939bf」表述**不再代表当前树**。远程 CI 与本提交之后的修复以 2026-12-18 修订为准；本节保留 2026-12-17 当时的修复记录。

当前历史：`af939bf` 与其改写提交 `f9b809a`（同一父提交 `f62bf47`，作者日期相同、内容不同）在 `5af33de` 合并；合并结果树等于 `f9b809a`。相对 `af939bf` 的实质增量就是第一阶段正确性修复（约 +5962/−469）。分支仍是 master 的快进后代（0 behind）。

已在代码中落地并有测试的项（对照《正确性修复执行计划-20261217》）：A1–A9、B1–B18，以及 B19（operand 按 user key 分摊，range tombstone 仍集中首文件）。用户已裁决的口径（显式 legacy 迁移、检查点 tmp+rename、默认强读己之写、SST 格式本轮不改、WAL tracking 不降级）与代码一致。

2026-12-17 远程 CI Run 1266（`5af33de`）**失败**，不是“本机曾全绿”可以代替的证据：
- Linux GCC：`test_manifest_recovery.cpp` 两处 `std::max(uint64_t, stoull)` 在 LP64 上类型推导失败，整库编不过。
- Windows：26/27 通过；`p1_write_path` case7 在 `TableReader::Open` 失败。根因是夹具把同 key 的 merge operand 按 seq **升序**写入，违反 meta 块「同 key 严格降序」契约，与 CP-D4 产品逻辑无关。

本次修订已修这两处，并修正仍与实现矛盾的注释（`version_edit.h` 的 AddFile 覆盖、`env.h` 的 O_APPEND、`version_set.h` 的孤儿清理口径、`compaction.cpp` 里“operand 全写首段”的过时句）。`scripts/linux_sanitizers.sh` 去掉 `halt_on_error=0` 与 `|| true`；`scripts/ci_linux_local.sh` 每次从空构建目录开始。新增 `lsm_bench_dual_sync`（A11）：sync=true 对 WAL fsync + MANIFEST boundary，raw fsync 只是文件系统下限，不是引擎 WAL-only 模式。

本沙箱 GCC 12.2 / 无 liburing / Release 全量清理重编译后 **ctest 27/27 通过**（14s 量级，临时文件系统）。`lsm_bench_dual_sync 80`：sync=true p50=0.126ms p99=0.288ms mean=0.140ms；sync=false p50=0.001ms；裸 pwrite+fsync p50=0.060ms。sync=true 约为一次裸 fsync 的 2.1 倍，与「WAL fsync + MANIFEST fsync」同数量级，但本沙箱 fsync 本身只有几十微秒到亚毫秒，**不能**当成用户 Windows 磁盘或掉电代价。io_uring 运行时、TSan/ASan 全量、掉电、Windows 复跑不在本沙箱证据内。

仍未做、且不构成已知正确性缺陷的项：历史台账逐条改写（R-13/R-15 总表等长文档）、CI 新增 ASan/UBSan 作业、SST unique-id 格式变更（用户已否决本轮改格式）、WAL tracking 降级（用户已否决）。B19 的残留重叠只来自不可拆分的 range tombstone，读路径跨 has_meta 文件聚合，正确性不依赖 meta 落在哪个文件。

**合并判断（修订后）**：P0 正确性缺陷与 Run 1266 的两处门禁失败已修；本地 Linux 回归全绿后可以推送并等待 CI 复跑。在 Run 1266 的后继运行于 Windows 与 Linux 都成功之前，不能把远程 CI 写成已通过。不在本修订中合并 master。

---

## 0. 审查基线与方法

| 项目 | 值 | 证据 |
|---|---|---|
| 当前 HEAD | `af939bf630ca337b22a55d6cfee629c8ac2976e5`（2026-12-16 06:03:44 UTC）"feat(integrity): check recovery dependencies while the database is open" | git log |
| master 位置 | `fd14bc0`（2026-12-13 19:48:30 +0800），即两分支 merge-base；master 无独有提交 | git merge-base / rev-list |
| 分支规模 | 领先 master **674 个提交**，**59 个文件**，**+16708 / −1233 行** | git diff --stat master...HEAD |
| 与用户提供 PDF 的关系 | PDF《正确性审查.pdf》审查基线为 `e31d98c`（2026-12-15 23:22 UTC），是当前 HEAD 的祖先；其后分支又推进 **121 个提交**（+4998/−290，29 文件）。PDF 引用的旧报告基线 `f301e456` 距 HEAD 共 217 个提交 | git merge-base --is-ancestor / rev-list |
| 合并请求 | GitHub PR #20（head af939bf → base master fd14bc0）已存在 | GitHub API |
| 当前 HEAD CI | **Run #1265（id 49731558779）completed / success**，三个作业全部通过：windows-msvc（Release 全量构建+回归+磁盘格式守护+tune smoke）、linux-gcc（Release 全量构建+回归+tune+soak+RocksDB A/B 3 轮 >256MiB）、linux-tsan（TSan 子集 smoke）。完成于 2026-12-16 06:10:44 UTC | GitHub Actions API（本轮直接核验，非引用台账） |

方法：六个领域并行完整通读当前代码（src/db.cpp 5323 行、wal.cpp 2033 行、version_set.cpp 1550 行、sstable.cpp 2291 行、compaction.cpp 1583 行、env_win.cpp 788 行、env_posix.cpp 450 行、rcu.h、async_io_uring.cpp、async_io_win.cpp、test_wal_recovery.cpp 4693 行、test_manifest_recovery.cpp 2681 行、test_data_integrity.cpp 2933 行、test_checkpoint.cpp 827 行等），逐文件对照 master 差异；完整通读 docs/正确性审查台账.md（1196 行）、正确性全面审查报告-2026-12-15.md（621 行）、正确性重构14项执行矩阵.md、WAL代际元数据与Reset事务化协议.md（270 行）、B4检查点实施笔记.md、API兼容承诺与磁盘格式兼容矩阵.md；对关键缺陷结论由主审亲自复读代码复核；外部实践经网络检索核验（来源见 §7）。

诚实声明（规则 1/6/8）：
- 本轮**未执行本地全量清理重编译**（规则 9 适用于编译动作；本轮以远程 CI 三平台全量构建为编译证据，CI 每次全新 checkout 等效全量重建）。按项目既定流程，Linux 实测由用户经 VS2026 远程同步自行完成。
- 所有"掉电级"结论均标注为未验证：现有崩溃测试是进程级 `_Exit`，OS 页缓存仍在（test_crash.cpp:224-226 自认），**测不出缺 fsync 类缺陷**。
- 凡标注"疑似/未验证"的条目，不作为已证实缺陷使用。

---

## 1. 总体结论（先行）

**技术路线正确、核心正确性机制已实质落地、当前 HEAD 三平台 CI 全绿；但尚不完全满足向 master 合并的条件。**

- **正确性**：WAL 代际元数据 + durable boundary、MANIFEST 权威恢复、SST 绕缓存全量验证、连续完成水位、RCU 生命周期治理、事务化 Reset、Checkpoint 写准入与全段预建、subcompaction 删除屏障——这些 PDF 审查关注的核心机制在当前代码中**已实现且大多有确定性故障注入测试支撑**，比 PDF 基线（e31d98c）有实质推进（121 个提交关闭了其中大部分缺口）。
- **完整性**：仍有 **1 个确认的恢复可用性缺陷**（序号空洞导致崩溃后整库拒开）、**2 个 Linux 异步 I/O 错误路径疑似内存安全缺陷**、**2 个压缩失败清理契约违背**、**1 个协议文档与实现冲突（legacy 静默升级）**、**1 个 API 承诺与实现不符（VerifyIntegrity 锚点复核）**，以及成体系的测试/文档滞后。
- **实用性**：fail-closed 方向与 RocksDB/PostgreSQL 主流演进同向，但**每次强 Sync 双持久化（WAL+MANIFEST）的代价没有任何量化基准**；已确认写在并发水位空洞期短暂不可见（弱于 RocksDB 默认读己之写）且未在 API 文档显著声明；检查点非原子发布属已声明契约但运维代价真实存在。

**合并门禁判断：有条件可合并。** 完成 §9.1 的 P0 清单（预计均为小改动+补测试）并就 §9.3 事项取得用户裁决后可合并；§9.2 的 P1 项可合并后跟踪。若坚持"PDF 十六领域 51 项台账全部关闭"作为门禁，则当前 14 个工作包在台账中全部 OPEN，尚远未达到——但该台账是审查进度记录，不等于产品缺陷清单，两者应区分（见 §6）。

---

## 2. 分支全貌与重构构成

674 个提交的主题分布（git log 统计）：test 约 187+、fix 117、docs 85、feat 27、ci 14、perf 2。核心生产代码变化集中在：

| 文件 | 变化量 | 重构主题 |
|---|---|---|
| src/db.cpp | +2649 行变化 | 写入漏斗/完成水位、WAL 代际接线、Flush/Compaction 提交状态机、CreateCheckpoint、VerifyIntegrity 三模式、RCU 发布 |
| src/wal.cpp | +677 | CAS 组提交、预算同步、segment 预建池、durable boundary 回调、事务化 Reset、StopAndSync 严格 FinalSync |
| src/version_set.cpp | +671 | Tag7/8/9 WAL tracking 状态机（运行期/回放共用）、候选 Version 预构建、commit 不确定单向熔断、快照重写、尾部修复 |
| src/sstable.cpp | +517 | ValidateFullIntegrity 绕缓存重读（Data/Index/Bloom/Footer/Meta）、ValidateKeyRange、merge operand 重复 seq 拒绝 |
| src/version_edit.cpp | +101 | Tag7/8/9 编解码防护、单例 tag 去重、未知 tag 拒开 |
| src/compaction.cpp | +138 | subcompaction Delete/operand 屏障、oldest_operand_seq 精确保留 |
| src/env_win.cpp | +46 | SyncDir ACCESS_DENIED fail-closed、复制回退 FlushFileBuffers、MoveFileExW WRITE_THROUGH |
| include/lsm/util/rcu.h | +214 | hazard 双检、TLS weak_ptr、注册失败回退、Domain 生命周期 |
| tests/* | 约 +11000 | WAL 51 case、MANIFEST 47 case、Checkpoint 14 case、data_integrity 独立模型+崩溃恢复、value_type 语义、真子进程崩溃 11 模式 |

master 侧无独有提交，合并为 fast-forward 语义，无冲突风险；PR #20 已建立。

---

## 3. 分领域审查结论

### 3.1 WAL（最高优先级领域）

**已验证闭环（正确性）**：
1. **发布顺序**：预建段 创建→文件 Sync→目录 Sync→MANIFEST 提交→io_mu_ 下发布（wal.cpp:1497-1584）；新代 创建→验空→Sync→关句柄→SyncDir→kCreate→构造 WAL（db.cpp:410-448）。测试 case36/43/46。
2. **PDF 问题 A（MANIFEST 已提交、内存发布失败）**：sticky Corruption 且保留文件（wal.cpp:1557-1573）；析构/FinalSync 只关句柄不删已提交段（wal.cpp:1386-1392、1630-1638）；重开按高水位核验（db.cpp:700-717）。case36/46。**已闭环**。
3. **PDF 问题 B（WAL Sync 成功、MANIFEST boundary 提交失败/不确定）**：返回错误+sticky（wal.cpp:1863-1869、690-706、1614-1623），绝不报强持久化成功；CommitStateUncertain 冻结 DB（version_set.cpp:1142-1151），重开由 MANIFEST 字节裁决。case47 含重开断言。**已闭环**。
4. **PDF 问题 C（乱序 Sync 回调）**：size/sequence 在 io_mu_ 内同点捕获（wal.cpp:1844-1847、656-661、1606-1612），按 (generation,segment) 键提交；DB 拒绝混合回退、容忍双回退旧回调与幂等重复（db.cpp:362-374）。case37/38/46 逐字节前缀断言。**机制成立，但乱序到达本身无确定性注入测试（仅代码防御）——部分闭环**。
5. **R-13（最高/中间 published segment 丢失）**：Open 与运行期 VerifyIntegrity 均要求 0..high-water 全存在且长度≥durable_size（db.cpp:700-717、4607-4626）。case25（中间段）/case51（最高段）。**tracked 域已闭环；legacy 域最高段丢失仍不可证（COMPAT-01 开放）**。
6. **恢复解析器拒绝矩阵**：边界内截短/半写/CRC/格式/零序/哨兵/非递增/边界劈记录/末序不符全拒（wal_recover.cpp:41-42、70-99、104-106、131-140、187-200）；sequence 空洞由 DB 连续号校验拒绝（db.cpp:894-897，主审已复核）。case2/3/4/16/18/35（逐字节劈点）/45。**已闭环**。
7. **StopAndSync/FinalSync**：strict/无后台也 FinalSync，幂等（wal.cpp:225-242、1626-1628）；轮转前校验旧 WAL 最终 Sync，失败即冻结（db.cpp:2608-2620）。case31/32/40。
8. **Flush 顺序**：SST+LastSequence+replay floor+obsolete 同一 edit 提交后才回收（db.cpp:2897-2932、3119-3139）；删除失败留无害孤儿。case49/50。
9. **R-15（事务化 Reset）**：`c5bcf85` 起实现 MANIFEST-anchored transactional Reset（wal.cpp:1911-2024），无参 Reset() 永久 fail-closed（wal.cpp:2028-2031，wal.h:191-192）；dc0dc4d 原子写者门禁；排空→FinalSync→factory→校验→不删旧代全成立，case39-44/46/48-50。**部分闭环**：DB 生产轮转不走 Reset 重载；Reset 二次崩溃、replacement 后台线程启动失败、factory OOM、旧代多段回收中断未覆盖（协议文档:260 自认）；kCreate uncertain/退休前崩溃均为进程内模拟（case42/43/48），crash_worker 11 模式无 Reset 真实 kill。台账 R-15 仍 OPEN 与代码实质进度不符（台账滞后，见 §6）。
10. **WAL-13 只读**（wal.cpp:168-171、wal_recover.cpp:214-225，Open 核验同套 db.cpp:664-750）、**WAL-14 Checkpoint 高水位**（按快照高水位预建全部空段 db.cpp:4238-4254）、**WAL-15 编号耗尽**（uint64 拒绝 version_set.cpp:1398-1399、uint32 段号不回绕 wal.cpp:1462-1469，case8/19/22）：**WAL 侧已闭环**。

**确认缺陷（主审已复核代码）**：
- **WAL-D1【确认·P0·恢复可用性】CAS 编码失败/普通 Append 失败留下序号空洞，崩溃后整库拒开。**
  - 路径：CAS 写者预留票号后 EncodeRecord 抛异常（OOM）→ 节点置 abandon 占位、**不置 sticky**（wal.cpp:433-435），该号段无字节但后续写继续被确认（wal.cpp:712 `ok = batch_ok && !abandon`，仅该写者收到错误）；DB 对普通 Append 失败同样只消耗号段不冻结（db.cpp:1531-1546，主审复核：返回 st，无 memtable_apply_failed_ 置位——与 s!=0 的异常路径 db.cpp:1516 不同）。
  - 后果：若此后进程崩溃且未 Flush，重开时恢复解析在空洞处 `record.sequence != recovered_sequence + 1` 抛错（db.cpp:894-897），**整库拒绝打开**——空洞之后的已确认数据全部不可达，直至人工干预。失败写本身未确认（返回错误），故不违反"已确认不丢"，但违反"未确认失败不应毒化后续已确认数据的可恢复性"。
  - 现状：case15 仅覆盖预留前失败；此路径**无测试**。
  - 修复方向（供裁决，不代实施）：编码失败/Append 失败即置 sticky 冻结（与异常路径对齐），或恢复协议显式容忍"已登记消耗的空洞号段"（需 MANIFEST 记录空洞，属重大协议变更需征询）。前者改动小且与现有 fail-closed 哲学一致。
- **WAL-D2【确认·P0·协议冲突】legacy 库普通 Open 静默升级 tracking、cutoff 由目录扫描生成。** 协议文档:65-68、:206 明令禁止；实际 db.cpp:997-1021（主审复核：1001-1002 取扫描最大代际为 legacy_max_generation，1013-1014 传入 CreateTrackedWalGeneration）、db.cpp:421-422 首次 Open 即 EnableWalTracking。非破坏性（legacy 文件保留重放、仍标 unverified），但**与已批准协议文字直接冲突**，且首次提交后旧二进制不可读（协议:195）。属 COMPAT-01，需用户裁决口径（显式迁移 API vs 修订协议承认自动升级），不能由审查擅自定论。

**仅缺测试**：乱序 Sync 回调确定性注入；Reset 二次崩溃/线程启动失败/factory OOM/旧代多段回收中断；kCreate-uncertain 真实 kill；掉电级（fsync 乱序落盘）验证。
**轻微**：test_wal_recovery.cpp 头部索引缺 case33-38（:10-59 vs main:4637-4689）；协议文档:125"临时文件+Rename"与:50"直接创建最终路径"自相矛盾（代码实为直创最终路径 wal.cpp:1505、db.cpp:410）。

**实用性**：fail-closed 代价高——任何元数据 I/O 失败即整库拒写需重开（db.cpp:1423-1426），瞬时故障无自愈路径（与 PostgreSQL fsyncgate 后 PANIC 哲学一致，属可接受取舍但应文档化运维预期）。每个显式 sync 批 = WAL fsync + MANIFEST Append+Sync 双持久化（version_set.cpp:1365、wal.cpp:690-691→db.cpp:375-377）；Windows FlushFileBuffers 约 1.17ms/次（env_win.cpp:173 注释）；比 RocksDB 仅跟踪 closed-WAL 更严格，**boundary 开销无量化基准**（协议:268 自认"应先量化再优化"）。

### 3.2 MANIFEST / VersionSet

**已验证闭环**：
- 编解码防护：剩余长度检查防越界（version_edit.cpp:48-63）、单例 tag 去重（169-198）、level>INT_MAX 拒绝（192/207）、tag6 下标/重复守护（225-226）、tag7/8/9 非法值拒绝（229-268）、未知 tag 拒开（270）。case17/24/33。
- PDF 列举的 11 项恢复防护**全部存在**：非法层号/零文件号（version_set.cpp:683-697，case16/26）、LastSequence 超 56 位域（680-682，case18）、LastSequence/LogNumber 回退（702-710，case20/21）、重复 Delete/重复 Add live（729-748，case25）、Delete 层号匹配（734-740，case23）、SST 身份/大小交叉验证（839-842，case19）、key range 交叉验证（843-849→sstable.cpp:2098-2204，case29/31/32）、尾部损坏备份+修复、备份失败拒绝修复（761-769，case4/27）、截断 Sync 失败拒开（777-778，case28）。
- **运行期提交前验证**（PDF 特别强调的第 11 项）：层号/reader 身份/ValidateKeyRange（957-978，case30）、文件身份语义（985-1046）、序列/LogNumber 回退（1051-1061）、**候选 Version 预构建后才 Append**（1050-1121，case12）、Append/Sync 异常→不确定冻结（1344-1374，case9/14）。
- WAL 状态机运行期/回放**共用单一实现**（96-227）：create 单调不重复、publish 连续+uint32 溢出防护、obsolete 须 floor 先推进、kSnapshot 仅限首记录、cutoff 不可变、边界字节/序列同进+全局重放序严格递增（214-224）。case34/40-45。提交 4e9dfcc/78ed727/48d93b2/0af025c/f8b48c3/7a6a68c 效果均已落地。
- 快照重写：tracking 全量保留（1211-1224）、obsolete 不复活（1214/1263-1266/135-137）、取号先递增防快照抢号（1405-1421，case38）、孤儿 WAL 推进号游标（262-289，case36）、Rename 失败旧 MANIFEST 仍权威（1306-1309，case7/46）、Rename 后 SyncDir 失败→不确定（1314-1318，case8/13/47）。**已闭环**。

**缺陷/风险**：
- **MF-D1【确认·低】注释失实+孤儿 MANIFEST 泄漏**：version_set.cpp:1268-1269、version_set.h:271 声称"Recover 会清理"孤儿 MANIFEST，实际 Recover 只清孤儿 SST（905-917）；快照切换失败或旧文件删除失败后 MANIFEST 孤儿永久残留。无正确性损害（号游标经目录扫描推进 259-295），但违反规则 11（代码注释同步）且长期运行磁盘泄漏。
- **MF-D2【确认·低】注释滞后**：version_set.cpp:938-947 函数头仍写"先 Append 后构建 Version"旧顺序（实际预构建 1050-1121，头文件 190-193 已更新）；version_edit.h:11"AddFile 覆盖"与现拒绝重复 Add 不符；测试头 case 清单漏 case22（36-37），main 注释"1..46"（2617）实为 47。
- **MF-D3【疑似·低】Delete 不存在的文件号两侧均静默忽略**（734-741 仅存在时校验；运行期 1012-1015 同）——语义一致但不拒绝伪造删除；快照重写对 last_sequence=0 文件丢 tag6 标记（1230-1235），仅影响 L0 年龄排序。
- **仅缺测试**：修复过程二次崩溃（备份→截断→Sync 间进程死亡）与真实掉电；备份自身 Sync 失败（759）、TruncateFile 失败（770）未注入；SST 最大 sequence 与 LastSequence 交叉验证仅在显式 VerifyIntegrity（db.cpp:5012-5018），**开库路径不做**。
- 设计说明：截断 Sync 失败后无自动从备份恢复，但备份已 durable、截断后文件干净可 strict 开（case28）；备份只写不读、开库不校验旧备份、下次修复直接覆盖；截断后不重解析而沿用内存已解析前缀（字节一致，可接受）。

**结论**：PDF 六项待验证中 1/2/6 已闭环，3/4/5 基本闭环（缺口为测试与开库期 max-seq 校验）。**未发现阻断性正确性缺陷**。47 个 case id、46 个测试函数，确定性故障注入覆盖 case4/7-15/22/27/28/46/47。

### 3.3 SST 与 DB::VerifyIntegrity

**已验证闭环**：
- **绕缓存重读五类对象**：DataBlock bypass_cache（sstable.cpp:2011）、Index 重读逐项比对（1864-1915，提交 0b985ac）、Bloom 重读（1971-1986）、Footer 重读+文件大小（1917-1949）、Meta 独立重读并与缓存分歧比对（2065-2074，提交 25325dd）。测试 BypassesBlockCache/MetaCache/FooterCache/IndexCache/DetectsMetaCacheDivergence（test_data_integrity.cpp:1795-2128），含 CRC 合法改写 Meta（1913-1999）。**缓存-磁盘分歧可被发现，已闭环**。
- 跨 DataBlock 全局排序（block.cpp:219-229 块内 + sstable.cpp:2030-2034 跨块，case CrossBlockBoundaries 1756-1791）；separator=块首键（2023-2026）；索引无缝/递增/句柄连续 ValidateIndexLayout（1827-1862），Open/OpenBatch 双路径（819、1821）；gap/duplicate-separator/alias-handle 三 case（1600-1750）。
- Bloom 假阴性逐 data key 检查（1991-1999，case 清空位图 2078-2128）。
- MANIFEST 范围**只许保守扩大**（sstable.cpp:2098-2204），Recover（version_set.cpp:843）与 LogAndApply 提交前（971）双守护；case29/30（test_manifest_recovery.cpp:1109-1249）。身份/大小（db.cpp:4984-4987、version_set.cpp:839/964）。
- Meta 校验：非法/倒序区间、seq=0、merge seq 重复拒绝（meta_block.h:215-256，提交 311ee0c；case 1130-1213）。
- **af939bf 新增**：kRecovery 核对 CURRENT→pinned MANIFEST、长度≥已提交、WAL 段连续性/durable 边界/序列连续、未申报非空 WAL 拒绝（db.cpp:4485-4788）；kReadPath 快照下迭代序+Seek/Get/MultiGet/前缀互证（4797-4903）；commit 不确定拒绝（4955）；失败不填 report（5079）；case RuntimeIntegrityModes 含删 WAL、改 CURRENT（2773-2817）。
- **参考模型独立性已闭环**：独立 std::map 实现（test_data_integrity.cpp:96-111），零产品内部调用；Get+Iterator 全量对照（116-189）、MultiGet（415/2636）、Snapshot（2481-2517）、多轮重启（2314-2368）+子进程 _Exit 崩溃恢复（2392-2476）均对照。PDF"模型不得调用产品内部 Merge 辅助"的要求已满足。
- CRC32C 能力边界如实声明（docs/正确性重构14项执行矩阵.md:186"只是随机损坏检测，不是密码学证明"；crc32c.h:4）。

**缺陷/风险**：
- **SST-D1【疑似·P0·API 承诺不符】** db.h:340-342 承诺"锚点变化返回 IOError"，实现仅在 Corruption 分支复核锚点（db.cpp:5065-5068）；**扫描期间 MANIFEST 追加而结果 OK 时不复核**，与注释不符。应补 OK 路径锚点复核或修订承诺（规则 11）。
- **SST-D2【疑似·低】** 无超时/中断机制，verify 挂死无保护（极端场景未验证）。
- **确认缺陷：未发现。**
- **仅缺测试**（代码已拦但无注入样本）：restart 重复/倒退/越界、shared 超长、InternalKey 截断/非法 tag（block.cpp:182-229）；解压长度不匹配（格式无原始长度字段，靠解压失败/结构校验兜底）；数据块 CRC 正确但结构非法（仅 index/meta 级有样本）；SST 整体截断/替换（仅字节翻转）；RangeTombstone-only SST、极值 sequence 写入拒绝、同 user key 多版本跨块显式样本（Get 补查逻辑 sstable.cpp:1021-1032）。
- 特殊 SST 已验：空 key（733-790）、单记录（2008-2014）、Merge-only（691-730）、Tombstone 半开边界（908-944）、空/倒区间拒绝（1177-1182）。
- **注释过时**：sstable.h:63-64"保留区清零/只解析前 36 字节"与:71"压缩类型恒 0"已过时（实际解析 meta 指针、类型 0/1/2）。测试注释诚实标注未覆盖（1386、1476、1258），良好。
- 验证报告字段：有时间（ops_report.h:214）、pinned_sequence/manifest_last_sequence、块/文件/段计数、not_proven 显式声明（db.h:174-176、ops_tool.cpp:495-498）；**缺扫描字节数、Version 标识、第一错误字节偏移**；非 OK 即不 PASS（已满足 PDF 要求）。

**实用性**：`lsm_ops verify --mode full` 只读打开可与写进程并存（ops_tool.cpp:79、467），JSON/退出码规范，对磁盘随机损坏、元数据篡改、WAL 依赖缺失、读路径分歧有真实运维价值。边界诚实：非密码学证明、不对照业务期望、不扫 obsolete WAL/MemTable（显式 not_proven）。PDF 建议的四模式（A SST/B 恢复/C 逻辑/D 端到端）中 A/B/C 已有对应实现，D（外部可信模型）仍由测试侧承担、产品 API 未提供——属合理边界而非缺陷。

### 3.4 写入路径 / RCU / 读路径一致性

**已验证闭环**：
- **连续完成水位**：预留槽→WAL 发号→插入→CompleteSequenceRange 吸收连续前缀（db.cpp:1463-1475、1724-1755）；乱序批挂起 completed_ranges_，失败批记消耗防复用。测试 snapshot case9/10（含 WAL 序号独立 oracle，test_snapshot.cpp:626-692）、data_integrity 并发批原子可见性（347-453，MultiGet 单视图断言无半批）。
- **RCU 生命周期**：Install 全程持 mu_、先 reserve 后 no-throw 发布（rcu.h:167-204）；Purge"hazard→计数→hazard"双检（340-345）；槽失败回退锁内 Ref（139-145、334-336）；TLS weak_ptr 防悬空（269-290）。内存序正确（seq_cst 双检+acq_rel 引用+mu_ 串行发布），**契约内无 use-after-free 窗口**。测试：Install/slot/purge 故障注入（data_integrity:274-340、test_lsm:277-293）、Domain 泄漏（test_mpsc_queue:51-61）、双管理器隔离+延迟释放（test_lsm:246-338）。**可控调度点测试存在**（BlockingCompactionFilter 精确卡住 GetSnapshot 与 filter 提交边界 data_integrity:1046-1096；case9 WAL 记录数屏障 376-394；seqlock epoch 检测 operand 重复应用 485-506），非纯随机压力——PDF 7.3 要求已部分满足。
- **异常 fail-closed**：水位发布失败冻结+保留 WAL+重开全量重放（db.cpp:1695-1709；wal_recovery case14 双 memtable 类型 1222-1284）；发布失败保留旧视图拒写（1186-1205）；序号前分配失败可重试不冻结（case12/13/15）。
- **读路径统一**：Get/MultiGet/Iterator/Prefix 均"先 pin SuperVersion 再采水位"（db.cpp:1879-1891、1840-1844、2307-2316）；MultiGet 单视图单水位；遮蔽+Merge 收敛于 ResolveWithMeta（read_primitive.h:52-124）。snapshot case4/5 多快照阶梯+墓碑遮蔽/回收。
- **Merge operand 生命周期修复**：删除 ClearMergeOperands，旧 operand 保留至表回收（write_primitive.h:39-48、memtable.h:107-114），消除隐式读者竞争；data_integrity:599-688 并发验证只读完整旧值/新值。
- **后台生命周期**：~DB 先 join bg_ 再 Shutdown 池再 final flush（db.cpp:1104-1151）；池构造失败显式 join 防死锁（thread_pool.cpp:22-37）；任务异常转 Status+回调（3330-3335）。
- **Iterator 物化键**：纯 Merge 键经 meta_keys_ 物化输出（db_iterator.cpp:126-160、254-277），data_integrity:167-176 强制断言不得豁免；前缀迭代器并发写稳定性已测（1283-1351）；算子捕获生命周期已测（2677-2716）。
- TSan：ci.yml:76-105 覆盖 mpsc/bench_mt/snapshot9×3+10/wal 12 例/data_integrity 全套/value_type7；atomic128 在 TSan 下强制 mutex 回退使同步边可见（atomic128.h:201-211）。

**缺陷/风险（按严重度）**：
- **WR-D1【确认·语义限制·中·需文档化】已确认写在水位空洞期不可见（含读己之写）。** 低 seq 批 B 在途、高 seq 批 A 完成返回 OK 后，隐式 Get 采水位 < B.first → A 不可见（db.cpp:1737-1754、1890-1891）。同一线程写 A 成功后立即读可 NotFound。这是连续水位+乱序完成的**固有设计取舍**（test_snapshot.cpp:706-710 注释明示"设计内"），非实现错误，但**弱于 RocksDB 默认线性化/读己之写**（RocksDB unordered_write 仍保留 read-your-own-write，见 §7.2）。合并前必须在 API 文档显著声明"并发写下已确认写可能短暂不可见"，否则用户易误判为丢数据。是否升级为强读己之写属重大语义变更，需用户裁决。
- **WR-D2【疑似·P0·内存安全】io_uring Wait 失败路径缓冲生命周期。** `io_uring_wait_cqe` 失败提前 return（async_io_uring.cpp:142-144，主审已复核），已提交 SQE 可能在飞，调用方 run_batch 返回错误后释放 footers/payload_buf（sstable.cpp:1586-1588、1614、1706）→ **内核 DMA 写已释放内存**；且 mode_ 残留 kUring（复位仅在 174 行全量收割后）、CQE 未消费致后续批次错位。liburing 维护者明确：必须收割目标 CQE 后才能释放 buffer（§7.6）。Windows 路径安全（Wait 逐笔 bWait=TRUE 收割全部，async_io_win.cpp:129-155）。**合并前应修复**（错误路径继续收割或标记 ring 失效并永久回退）。
- **WR-D3【疑似·P0·崩溃】uring 回退线程创建无异常守卫。** ThreadPoolFallback 循环 emplace_back 无 try/catch（async_io_uring.cpp:202-211，主审已复核），线程资源耗尽抛异常时 joinable thread 析构 → std::terminate。对比 DB 并行 flush 已正确处理（db.cpp:3050-3066）、subcompaction worker 创建已有守卫（compaction.cpp:1185-1208）。修复成本低。
- **WR-D4【疑似·低】DrainCas 未包异常**（wal.cpp:472、485、805、817）：若内部抛出则 cas_leader_ 永置 true，其余写者自旋等 done 挂死。实际 cas_io_buf_ 预留 128KB、单批≤64KB 不扩容，append 实践不抛；CommitDurableBoundary 已全包。理论窗口，建议补守卫。
- **WR-D5【潜在·低】SetBaseSeq CAS 失败未刷新 neu.lo**（mpsc_queue.h:174-179）：仅"无写者"契约下调用（构造/轮转独占），当前不可达，契约破坏即触发。
- **WR-D6【确认·P1·后台错误传播不足】普通 flush/compaction I/O 错误仅日志+回调+重试，无 sticky bg_error_ 拒写**（db.cpp:5171-5172）；持续盘错下写入靠背压 stop 兜底。PDF"后台错误必须传递到 DB 状态而非仅日志"未完全满足（WAL/MANIFEST 路径已 sticky，SST 后台路径未）。
- **仅缺测试**：Merge/DeleteRange 按批 sync 重载（af939bf 新增，db.cpp:1303-1333 同一 WriteInternal 漏斗，构造上一致）无专项测试（test_write_options 仅 Put/Delete/Write）；无通用线性化历史检查器（case9 WAL oracle 是强针对性验证）。
- **功能缺口**：**无反向迭代**（include 无 Prev/SeekToLast/SeekForPrev）——PDF 八节"反向 Iterator 与正向一致"无从验证；属功能缺口而非正确性缺陷，按需求决定是否阻塞。
- **注释滞后**：test_model_consistency.cpp:58-59"迭代器不输出纯 Merge key"已过时（现会输出，豁免弱于 data_integrity 严格版）；db.cpp:1943-1965 L0 Bloom 注释重复且 p99 数字矛盾（50 vs 33）；test_edge_cases.cpp:72、74 重复赋值。model_consistency 模型独立（std::map）但单线程。

### 3.5 Checkpoint / Compaction / Merge / DeleteRange / Subcompaction

**已验证闭环**：
- **Checkpoint 全链**：门禁→排空→Flush→冻结→快照→链接/复制→WAL 预建→SyncDir→RAII 解闸（db.cpp:4150-4274；写者等待 1407-1418）；case2/11/12。失败清理后 SyncDir（db.cpp:4194、4289，提交 d87a660）+异常路径兜底（4276-4300）；case9/13/14（Append 异常、父目录 Sync 失败、末次 SyncDir 失败+重试）。Windows 复制回退 FlushFileBuffers（env_win.cpp:744-756，提交 65bf17e；case8 强制回退）。**WAL 高水位全段预建 0..N**（db.cpp:4242-4254；version_set.cpp:1502-1507 同锁捕获；case10 九段验证）——PDF 发现的缺段 bug 已修复闭环。
- **Compaction 提交状态机**：串行 Run 失败全清理（compaction.cpp:715-724 cleanup_outputs，主审已复核：删当前半成品+全部已定型输出+清空元数据）；SyncDir/重开失败删输出（db.cpp:3961-3985）；MANIFEST 失败保留双方（4007-4011）+不确定态单向熔断（version_set.cpp:1344-1374、979-980）；文件身份/重复 Add/Delete 层级校验（985-1046）。test_lsm.cpp:1368-1488、test_manifest_recovery:734、wal case42/47。
- **Subcompaction Delete 屏障**（提交 0d38862/1815a56/af856ce）：oldest_operand_seq 预计算+精确保留（compaction.cpp:1277-1288、1506-1527）；operand 全保留 can_drop=false（1356）；test_value_type_semantics Test7 覆盖首段/后段 Delete、后段 Put 屏障+重开。worker 创建失败回退 inline 有守卫（1185-1208，主审复核）。
- **读原语唯一实现**遮蔽+operand 生命周期（read_primitive.h:61-124），operand 全局 seq 排序去重（meta_query.h:98-115）；FullMerge 失败上抛 IOError。
- **DeleteRange** begin>=end 拒绝（db.cpp:1305）；半开边界、快照组合、多轮不复活、崩溃模型（test_value_type_semantics Test4/6、test_data_integrity:1216/2481/2384-2475）；RT 参与 SST 区间（db.cpp:2769-2791、compaction.cpp:775-801）且提交/恢复双向校验（sstable.cpp:2164-2202）。
- **崩溃测试真实性**：真子进程 _Exit(3)，11 模式（test_crash.cpp:341-347；crash_worker.cpp:389/285/346），exit=3 硬门禁、未命中必 FAIL（test_crash.cpp:201-202）。覆盖 WAL/SST/MANIFEST/CURRENT/序号窗口。

**缺陷/风险**：
- **CP-D1【确认·P0·契约违背】RunSubcompaction 部分段失败不清理已成功段输出。** compaction.cpp:1216-1219（主审已复核）：汇总循环遇首个失败 s.st 直接 return，已成功段的输出文件与 metas 不清理；违反 compaction.h:181"失败清理、outputs 清空"契约。孤儿留盘至重开才被 Recover 回收（version_set.cpp:905-917）。无数据损坏，但空间泄漏+注释失实。串行路径有 cleanup_outputs 而 subcompaction 分支（686-689）直接返回无清理包装。
- **CP-D2【确认·P1】Filter/归异常路径不走 cleanup_outputs**（compaction.cpp:1033 无 try；单任务 RunCompactionJob 无 catch，db.cpp:3875）：半成品输出泄漏为孤儿；仅 Status 失败有清理。
- **CP-D3【确认·P1·设计取舍已文档化】Checkpoint 非原子发布（CP-02）。** 仍直写最终目录，无 tmp+rename、无完成标记；**CURRENT 反而最先写**（version_set.cpp:1535-1547；db.cpp:4212 先于 SST/WAL 物化 4218-4270）；提交 21d8c67/13574d5 仅改注释（db.cpp:4206-4211、db.h:317-318 明示"CURRENT 非 ready 标记，仅 API 返回 OK 保证可用"）。中途崩溃留下含 CURRENT 的半套目录，重开因缺 SST 报 Corruption（fail-closed，不会误用），重试被非空拒绝（db.cpp:4139），**须人工清理**。RocksDB 现行实现即 tmp+rename+目录 fsync+失败清理（§7.8），本分支落后于该实践。**属重大设计改变，需用户批准后实施**（矩阵:131 已列）。
- **CP-D4【疑似·性能/不变量】** 串行 Run 与 subcompaction 把全部 meta 写入首输出文件并扩区间（compaction.cpp:794-801、1326-1333），使 L1 区间重叠、二分退化线性扫（RefreshLevelLayout 按事实判定，正确性无损）。
- **仅缺测试**：checkpoint 创建中途进程崩溃/掉电（crash_worker 无 checkpoint 模式）；CURRENT.tmp Rename 失败注入；检查点上 Compact 后重开；并发写+检查点完整参考模型（case2 只验基础键）；旧 SST 删除失败注入；Filter 异常；RT 跨分区专项；空/超大 Merge operand、FullMerge 失败端到端；"中途析构""多任务提交竞态"无专项注入。无 DeleteFilesObsolete 独立函数，回收内联于 CommitCompactionJob:4013-4021。
- 说明：d616a11 系列提交仅修测试确定性（max_levels=2 强制 bottommost 跨 SST PartialMerge），非引擎修复。Filter 无失败通道（返回值语义），PDF"Filter 返回失败/部分处理"场景在当前 API 下不存在，异常路径见 CP-D2。
- 轻微：env_win.cpp:656-657 死代码重复判断；test_value_type_semantics.cpp:356 等 DIAG 用"\\n"字面量。

### 3.6 跨平台持久性 / 故障注入 / CI / 兼容性

**已验证**：
- Windows SyncDir 收紧：删除只读回退，ACCESS_DENIED 不再伪装成功（env_win.cpp:649-672）；best-effort 仅限 INVALID_FUNCTION/NOT_SUPPORTED（669-670）；降级声明在注释/文档层（env.h:97-100、db.h:315-316）。Rename 用 MoveFileExW REPLACE_EXISTING|WRITE_THROUGH（583-590），同卷原子。
- POSIX：Linux fdatasync/macOS fsync（env_posix.cpp:130-137）；创建后 SyncDir（db.cpp:417、wal.cpp:1545）、rename 后（version_set.cpp:1314，失败置 commit_state_uncertain）、快照后（1248）；截断由调用方补 Sync（wal_recover.cpp:243-250、version_set.cpp:774-778）；错误传播完整。
- 显式按批 sync 不被预算降级（wal.h:147-156；test_write_options.cpp:372 守护）。
- 故障注入：命中验证充分（大量 !IsArmed() 断言，test_manifest_recovery.cpp:332 等）；**INJECTION_MISS 绝不记 PASS（确认）**；崩溃 exit=3 硬门禁。
- CI：MSVC+GCC 全量 ctest（crash 已注册 CMakeLists.txt:405，两平台都跑）+tune/soak/A-B；TSan 子集（ci.yml:83-105）；每次新 checkout 等效全量重建。
- **API/磁盘格式兼容（除一处已文档化破坏外闭环）**：VerifyIntegrity 为本分支新增，单参重载保持 kLiveSst（db.cpp:4948-4950）；Merge/DeleteRange 重载纯增量（db.h:227、238）；NewPrefixIterator 加默认参数（db.h:306）源码兼容、ABI 不兼容；**WAL::Reset() 无参从 master 的真实重置（master wal.cpp:1565）改为永久 InvalidArgument（wal.h:191-192）——语义破坏，矩阵 §2.4 已声明**；tag7-9 旧二进制拒开、新代码读旧 tag1-6、tag9 v1 按 cutoff=0（version_edit.cpp:260-263），文档与实现一致。
- A/B 公平性：实际对比在 bench_ab_rocksdb.cpp（ops_tool 是运维工具无对比）：同 sync 语义（330-336 对 623-624）、同预生成键、同并发、交替轮次、错误轮作废，方法论公平。

**缺陷/风险**：
- **PL-D1【确认·低】死代码**：env_win.cpp:656-657 不可达重复句柄检查。
- **PL-D2【确认·低·规范】CMakePresets.json 构建类型大小写混用**：:11 "release"、:38 "debug" 小写，:65/99 "Debug"、:106/124 "Release" 标准；:104/122 描述写 RelWithDebInfo 实值 Release（主审 grep 复核）。CMake 旗标变量按大写查找，小写通常仍生效（**优化旗标是否实际缺失需实测确认，不作断言**）；显示名与实值不符为确认文档失配；CI 自行传 -DCMAKE_BUILD_TYPE 不受 preset 影响，仅本地构建受波及。建议统一标准大小写。
- **PL-D3【疑似·中】env_posix.cpp:271-275 FileExists 把权限错误报成 NotFound**，违反 env.h:115 契约（Windows 端正确区分 env_win.cpp:523-528）。
- **PL-D4【疑似·中】readdir/FindNextFileW 不区分错误与枚举结束**（env_posix.cpp:336-343、env_win.cpp:630），失败静默返回部分列表；恢复靠 GetChildren 发现 WAL 段，理论上可漏段（**未验证**，需注入枚举中途失败测试）。
- **PL-D5【疑似·低】macOS fsync 不保证物理落盘（需 F_FULLFSYNC）**，env_posix.cpp:131-132"等价兜底"过强；macOS 不在 CI。
- **PL-D6【确认·权衡】删除后无 SyncDir**（db.cpp:2702-2721、4016；version_set.cpp:1272），掉电可复活已删文件；恢复以孤儿清理/replay floor 容忍（db.cpp:736-742）。属已声明权衡，但应在持久性契约文档明示。
- **PL-D7【确认·低】kKillPartial 忽略半写返回值**（test_support.h:273、290），无字节级变化断言；故障注入无目标文件存在预检、无 PRODUCT_FAIL/FIXTURE_FAIL/ENV_FAIL/INDETERMINATE 结果分类（PDF 十五节要求未满足）；崩溃为进程级，OS 页缓存仍在（test_crash.cpp:224-226 自认），**测不出缺 fsync**。
- **PL-D8【确认·P1·CI 门禁缺口】无 ASan/UBSan**；scripts/linux_sanitizers.sh:45-49 TSan halt_on_error=0 且 `|| true`（本地脚本竞争不门禁；CI 的 linux-tsan 作业为独立子集 smoke）；ci_linux_local.sh 复用构建目录不清理（44-48，与规则 9"全量清除后重编译"冲突——该脚本是本地复刻工具，建议改为每次清理）、TSan 仅 3 目标（63-65）少于 CI；CI A/B 仅 sync=0（ci.yml:62-63），**强 sync 路径无 A/B 数据**。
- **注释失同步清单（确认，规则 11）**：①env_posix.cpp:361-362"带 O_APPEND"vs 369-371 已移除；②env.h:138"OPEN_ALWAYS / O_APPEND"过期；③env.h:51、env_win.cpp:176"全库唯一 Flush 调用点是 WAL Reset"vs 实际 6 处（sstable.cpp:610、buffered_writable_file.h:117、wal.cpp:670/1598/1682/1857）；④env_win.cpp:581-582/638-639 与 667-668 自相矛盾（WRITE_THROUGH 说成目录落盘兜底属过度声明）；⑤兼容矩阵:11 列出不存在的 ReleaseSnapshot（db.h:285 为 RAII）；⑥CMakePresets 显示名；⑦docs/P0-实施进度.md:22 仍描述旧 ACCESS_DENIED 行为。
- **强持久化契约**：是"明确降级"非静默 OK（unsupported 边界有文档），权限等错误如实传播；但**调用方无法区分真持久与 best-effort OK**，无运行期能力分级 API（PDF D0-D3 建议未实现）。Windows 目录持久化无文档化 POSIX 等价保证（§7.5），跨平台声称同等 durable boundary 需谨慎。

---

## 4. 确认缺陷与风险汇总（分级）

| 编号 | 级别 | 性质 | 摘要 | 关键证据 |
|---|---|---|---|---|
| WAL-D1 | **P0** | 确认·恢复可用性 | CAS 编码失败/普通 Append 失败留序号空洞，崩溃后整库拒开，已确认数据不可达 | wal.cpp:433-435/712；db.cpp:1531-1546、894-897 |
| WR-D2 | **P0** | 疑似·内存安全 | io_uring Wait 失败提前返回，在飞 SQE 的 buffer 被释放（内核 DMA 写已释放内存）+CQE 错位 | async_io_uring.cpp:142-144/174；sstable.cpp:1586-1614 |
| WR-D3 | **P0** | 疑似·崩溃 | uring 回退线程创建无异常守卫→std::terminate | async_io_uring.cpp:202-211 |
| WAL-D2 | **P0·需裁决** | 确认·协议冲突 | legacy 普通 Open 静默升级 tracking、cutoff 由扫描生成，违反已批准协议 | db.cpp:997-1021、421-422；协议:65-68/206 |
| CP-D1 | **P0** | 确认·契约违背 | RunSubcompaction 部分段失败不清理已成功输出（孤儿+注释失实） | compaction.cpp:1216-1219、686-689；compaction.h:181 |
| SST-D1 | **P0** | 疑似·API 承诺不符 | VerifyIntegrity OK 路径不复核锚点，与 db.h 承诺矛盾 | db.h:340-342；db.cpp:5065-5068 |
| CP-D3 | P1·需裁决 | 确认·设计取舍 | Checkpoint 直写最终目录、CURRENT 最先写，崩溃留半成品需人工清理 | version_set.cpp:1535-1547；db.cpp:4206-4212/4139 |
| WR-D1 | P1·需文档化 | 确认·语义限制 | 水位空洞期已确认写短暂不可见（弱读己之写），API 未显著声明 | db.cpp:1737-1754/1890-1891；test_snapshot.cpp:706-710 |
| WR-D6 | P1 | 确认·错误传播 | 普通 flush/compaction I/O 错误仅日志重试，无 sticky 拒写 | db.cpp:5171-5172 |
| CP-D2 | P1 | 确认·泄漏 | Filter/归并异常路径不清理半成品输出 | compaction.cpp:1033；db.cpp:3875 |
| PL-D8 | P1 | 确认·CI 缺口 | 无 ASan/UBSan；本地 TSan 脚本不门禁；本地脚本不清理构建目录；A/B 仅 sync=0 | ci.yml:62-63/83-105；linux_sanitizers.sh:45-49；ci_linux_local.sh:44-48 |
| MF-D1 | 低 | 确认·泄漏+注释 | 孤儿 MANIFEST 永久残留，注释声称 Recover 清理失实 | version_set.cpp:1268-1269/905-917；version_set.h:271 |
| PL-D3/D4 | 中 | 疑似 | FileExists 权限错误误报 NotFound；目录枚举错误静默截断（理论漏 WAL 段，未验证） | env_posix.cpp:271-275/336-343；env_win.cpp:630 |
| WR-D4/D5 | 低 | 疑似/潜在 | DrainCas 无异常守卫（理论挂死）；SetBaseSeq CAS 失败未刷新（当前不可达） | wal.cpp:472/485；mpsc_queue.h:174-179 |
| CP-D4 | 低 | 疑似·性能 | 全部 meta 集中首输出文件扩区间，L1 二分退化 | compaction.cpp:794-801/1326-1333 |
| PL-D1/D2/D5/D6/D7、MF-D2/D3、SST-D2、注释清单 | 低 | 确认/疑似 | 死代码、preset 大小写、macOS F_FULLFSYNC、删除后 SyncDir 权衡、注入断言不足、注释滞后等 | 见 §3 各节 |

---

## 5. 与 PDF 审查（e31d98c 基线）的增量对照

PDF 之后 121 个提交实质关闭/推进的缺口：

| PDF 提出的问题 | 当前状态 |
|---|---|
| R-15 事务化 Reset 未实现 | **已实现**（c5bcf85/399fc9b、dc0dc4d 原子门禁、a0a1344/3c2b1fc 严格 FinalSync、9cf1f36 空输出前置、98ff669 路径校验），case39-50 覆盖；剩余：二次崩溃/线程启动/OOM 矩阵、DB 生产轮转不走 Reset 重载 |
| WAL-01/02 最高/中间段丢失 | **已闭环**（case25/51，Open+运行期 VerifyIntegrity 双核验） |
| WAL-04/05 boundary 丢失/Sync 成功 MANIFEST 失败 | **已闭环**（case47/50d5e46，不确定冻结+重开裁决） |
| WAL-08 重复 sequence/空洞 | **已闭环**（490cc6d 拒绝缺失记录、f8b48c3 重放序校验，case45/010438f） |
| Durable boundary 字节劈点矩阵 | **已闭环**（5a4da5c 逐字节偏移+sequence 绑定穷举，case35） |
| MANIFEST 快照重写丢 WAL 元数据 | **已闭环**（6e76a5b/acec3f5，case46/47） |
| SST Index/Meta 缓存分歧 | **已闭环**（0b985ac/25325dd/f69d932，五类绕缓存重读+分歧检测） |
| Merge operand 重复 sequence | **已闭环**（311ee0c/a4f0d9c） |
| Subcompaction Delete/operand 屏障 | **已闭环**（1815a56/0d38862/af856ce，Test7） |
| Checkpoint 缺段/并发创建/父目录 Sync/失败清理 | **已闭环**（全段预建 case10、d87a660 清理后 SyncDir、f40985c、65bf17e Windows 复制 flush） |
| VerifyIntegrity 仅 live SST | **大幅推进**（af939bf kRecovery+kReadPath，运行中恢复依赖核验；MemTable/obsolete WAL/外部模型显式 not_proven） |
| CP-02 检查点原子发布 | **仍未实现**，已文档化为契约（CURRENT 非 ready 标记）；需用户批准 tmp+rename 方案 |
| legacy 迁移（COMPAT-01） | **仍开放**，且实现与协议文字冲突（WAL-D2） |
| 双 Sync 性能量化 | **仍无实测** |
| 掉电级/二次崩溃矩阵 | **仍缺**（进程级崩溃已真，掉电未验） |
| PDF 十九节 CI 进行中（Run #1145） | **已被取代**：当前 HEAD Run #1265 三作业全绿（本轮直接核验） |

PDF 的问题编号（SST-01/RCU-01/WRITE-01/COMP-01/CP-01/PLATFORM-01/VERIFY-01/ASYNC-01/RESOURCE-01/COMPAT-01/CI-01）是 PDF 自拟的审查编号，**仓库台账中不存在这些编号**（台账仅用 R-xx/G-xx 与 14 工作包；CP-02 见于矩阵:131/164）。对照映射见 §6。

---

## 6. 历史台账与文档核对

### 6.1 问题状态总表（台账记录 vs 代码核实）

| PDF 编号 | 台账/矩阵映射 | 台账状态（记录位置） | 代码核实（HEAD af939bf） |
|---|---|---|---|
| R-13 | R-13 | OPEN/P0 已批准；总表停 c7bd09e1/12-15（台账:86），21-23 轮已记实现 | db.cpp:664-749 高水位/长度核验**已实现**；总表滞后 |
| R-15 | R-15 | OPEN/P0 已批准；总表:88 称"未实现"，18.9-18.13（1071-1166）已记 c5bcf858 实现 | wal.cpp:1911-2024 事务化 Reset **已实现**；总表滞后；验收矩阵未闭 |
| R-25 | R-25 | P0 设计阻断（台账:818-829，12-15）；MANIFEST 锚定已获批（:835），无显式关闭记录 | MANIFEST 权威锚点已取代 sidecar-only，**实质已落地**，待正式关闭 |
| R-14 | R-14 | 总表:87"修复已提交、CI 待完成"（12-15） | version_set.cpp:843+971 双重 ValidateKeyRange **已实现** |
| SST-01 | 包5 | OPEN（矩阵:50，12-16） | 绕缓存全量扫描 db.cpp:4992 已实现；注入样本缺口见 §3.3 |
| RCU-01 | 包7/8 | OPEN（矩阵:52-53） | rcu.h 双检/回退/TLS 已实现+可控调度测试；线性化检查器缺 |
| WRITE-01 | 包9 | OPEN（矩阵:54） | 完成水位已实现；WR-D1 语义需文档化、B6 重载缺测试 |
| COMP-01 | 包11 | OPEN；子项 0d38862d 三平台回归过（台账:977-979） | 屏障已修；CP-D1/D2 清理缺口新发现 |
| CP-01 | 检查点包 | OPEN（台账:938/961） | 写闸门+全段占位已实现（db.cpp:4150-4270） |
| CP-02 | CP-02 | OPEN，**需用户批准**（矩阵:131） | 未实现原子发布；矩阵:130 称清理缺 SyncDir 已过时（db.cpp:4194 已实现） |
| PLATFORM-01 | 包13 | OPEN | env_win.cpp:669-670 仅两种 unsupported best-effort，其余 fail-closed；能力分级 API 缺 |
| VERIFY-01 | 包6 | OPEN，af939bf 已记录（台账:1168-1188、矩阵:162-186） | db.cpp:4952-5081 kRecovery/kReadPath 已实现；台账证据仅本地 Linux——**本轮已核远程 CI 全绿，可回填** |
| ASYNC-01 | 无专项记录（报告:327 列风险） | — | async_io_win/uring/scheduler 存在；WR-D2/D3 新发现 |
| RESOURCE-01 | R-12/R-17 | 已修复待验证（台账:82/90，12-15） | 未逐项验证（OOM 注入部分覆盖 case12-15） |
| COMPAT-01 | legacy 迁移 | OPEN（协议:68/189） | **WAL-D2 冲突**，需裁决 |
| CI-01 | 包14 | OPEN；HEAD 仅本地 Linux ctest 27/27（台账:1186-1188） | **远程 Run #1265 三平台全绿（本轮核验），台账可回填** |

台账整体更新至 af939bf；细节轮精确 CI 证据停在 a0a13447/9e0beef2（Run#1191/1192，台账:1156）。**14 个工作包全部 OPEN（矩阵:44-61、台账:1195），无一项声明整体完成**；子项证据多停在旧提交（包3 引 01ec49a0/38ebd046/dc0dc4d8；包11 引 0d38862d；包1/4 引 Run#1158/27326d8f；包2 第34轮 Run#1237/5a4da5c2 结果未回填，矩阵:154）。

### 6.2 文档矛盾与滞后清单（规则 11/12 相关）

1. **协议 vs 代码（已证实）**：协议:65/68/206 禁"普通 Open 静默升级、cutoff 由目录扫描生成"；db.cpp:1001-1002/421-422 实际这样做（WAL-D2）。
2. **协议自相矛盾**：:50"直接创建最终路径"vs:125"必须临时文件 Sync+原子 Rename"；:107 故障矩阵仍列元数据临时文件/Rename（sidecar 残留）。代码直创最终路径（wal.cpp:1505、db.cpp:410）。
3. **台账总表滞后**：R-15（:88）/R-13（:86）总表与 18.9 节及代码矛盾。
4. **CP-02 文档与代码一致**（非原子发布已声明为契约），但矩阵:130"清理缺 SyncDir"滞后（代码已实现）。
5. 协议:3"尚未代表代码已实现"、:184-191"尚未实现"清单（回调/Reset）已被 10.7 覆盖但旧文未删。
6. **台账编号复用**：R-10/11/12/13 用于不同问题（:79-85 vs :96 等），易误读。
7. **测试索引缺漏（属实）**：test_wal_recovery.cpp 头部缺 case33-38（:44→:45 从 30 跳 39；正文 2111/2489/2533/2656/2757/3815 存在）；test_manifest_recovery.cpp 缺 case22（:36→:37；正文 1455、注册 2642）；WAL case46-51、MANIFEST case46/47（12-16 提交）台账/矩阵均未记录。
8. 其余注释失同步见 §3.2/3.3/3.4/3.6 清单（db.h:340、sstable.h:63-71、version_set.cpp:938-947/1268-1269、version_edit.h:11、compaction.h:181、env.h:51/138、env_posix.cpp:361-362、env_win.cpp:176/581-582、test_model_consistency.cpp:58-59、db.cpp:1943-1965、P0-实施进度.md:22、兼容矩阵:11、CMakePresets 显示名）。

### 6.3 性能证据现状

- **WAL+MANIFEST 双 Sync：无实测**（协议:268 仅定性"额外延迟…应先量化"；台账:1166"成本更大"；checkpoint 写闸门延迟亦未量化，台账:961）。
- 已有局部数据：Windows FlushFileBuffers ~1.17ms/次（重构技术方案:655、env_win.cpp:173）；flush 分解 37.8ms 占 46%、SyncDir 2.4ms、MANIFEST Append+Sync 2.7ms/3%（写优化-候选实测:39-42）；组提交摊薄 3-15x 但端到端无收益（读写路径分析与重构经验总结:193）。
- RocksDB 对比仅小样本 sync 关（measured-results:44-53：顺序写 9.44e5 vs 3.40e5 占优，2 线程写 1.77e5 vs 3.43e5 落后）；CI 三轮 >256MiB A/B 只记"success"，**无数值归档**。

### 6.4 需用户裁决事项（规则 12：重大改变征询）

| 事项 | 依据 | 说明 |
|---|---|---|
| ① CP-02 检查点原子目录发布（tmp+rename+SyncDir+失败清理） | 矩阵:131；RocksDB 现行实践 §7.8 | 重大设计改变，改变目录协议；当前"直写+CURRENT 非 ready 标记"已文档化，是否升级需批准 |
| ② SST 文件格式增强（Index CRC/文件 ID 等） | 矩阵:95 | 磁盘格式变更，影响兼容矩阵 |
| ③ WAL tracking 降为 closed-only 或前驱链 | 协议:268 | 性能取舍；PDF 建议先完成正确性闭环+基准再议，不建议现在改 |
| ④ legacy 显式迁移方案 vs 修订协议承认自动升级 | 协议:68；WAL-D2 | 当前实现与协议冲突，必须裁决口径 |
| ⑤ WR-D1 读己之写语义：文档化声明 vs 升级为强保证 | db.cpp:1737-1754 | 升级属重大语义变更 |
| ⑥ 合并 master 本身 | 报告:9/375；用户原始请求 | 本报告即供此决策；R-13/R-15 及 MANIFEST tag 扩展已获批（台账:835、协议:139），无需重复征询 |

---

## 7. 外部技术实践对照（2025-2026 检索核验）

1. **RocksDB WAL 跟踪**：MANIFEST 以 WalAddition/WalDeletion 记录 WAL 全生命周期；恢复校验已 sync WAL 存在性与大小≥最后 synced size，未 sync 跳过；**官方有意只跟踪 closed WAL 的 sync 尺寸，live WAL 的 sync=true 不逐次记录**（避免每次 sync 写 MANIFEST 拖慢写入/膨胀）；main 默认 false 但 wiki 建议生产开启（Meta 社交图谱全集群已启用）；实验性 track_and_verify_wals（前驱链、无 WAL 空洞）默认 false。错误实践：仅列目录回放 WAL，缺失/损坏静默恢复（issue #6288）。→ 本分支逐次 boundary 比 RocksDB 更严格，方向同向但代价已知；"最高段丢失必须发现"在 tracked 域已等价实现。
2. **RocksDB 写入可见性**：默认低 seq 未完成不推进快照 seq（连续水位）；**unordered_write=true 仍保留 read-your-own-write**（放弃快照不可变性）；two_write_queues 引入 last published sequence number。→ 本分支 WR-D1（空洞期读己之写不保证）**弱于 RocksDB 任何公开配置**，必须文档化或裁决升级。
3. **SQLite WAL 顺序契约**（wal.html §2.3 原文）："The WAL must be synced to persistent storage prior to moving content from the WAL into the database and the database file must be synced prior to resetting the WAL." → 本分支 Flush 单 edit 提交后才回收、Reset 前 FinalSync，**与契约一致**。错误实践：synchronous=NORMAL 断电不持久；WAL-reset 竞态（3.7.0-3.51.2，3.51.3 修复）。
4. **Linux fsync/目录 fsync/错误报告**：man7 明确文件 sync 不含目录项，create/rename/delete 后须 fsync 父目录；errseq_t（4.13+）每错误只报一次，**重试 fsync 可能假成功**；fsyncgate 后共识：fsync 失败即 PANIC/崩溃恢复（PostgreSQL 12、InnoDB、WiredTiger）。→ 本分支 fail-closed+重开裁决**符合主流共识**；删除后缺 SyncDir（PL-D6）是已知权衡，靠孤儿清理容忍，应文档化。
5. **Windows 目录持久化**：FlushFileBuffers 需 GENERIC_WRITE（只读句柄 ACCESS_DENIED）；目录句柄需 FILE_FLAG_BACKUP_SEMANTICS；**官方未承诺目录句柄 flush 能持久化目录项**，MS Q&A 确认无文档化 POSIX dir-fsync 等价物；MoveFileEx MOVEFILE_WRITE_THROUGH 返回时文件已在盘上移动；NTFS rename 日志化但不等价 POSIX 语义组合。→ 本分支 ACCESS_DENIED fail-closed 修复正确；best-effort 边界与"无运行期能力分级"是真实缺口；**跨平台声称同等 durable boundary 需谨慎**（env_win.cpp:581-582 过度声明应修正）。
6. **io_uring 缓冲生命周期**：维护者 axboe："you cannot rely on cancelation until the request targeted for cancelation has posted the CQE"；已下发硬件的 IO 不可取消；close(fd) 不取消在飞请求；**wait 失败/提前返回后内核仍可能写用户 buffer，必须收割目标 CQE 后才能释放**。→ WR-D2 违反该契约，属真实内存安全风险，合并前应修。
7. **CRC32c 定位**：LevelDB masked crc32c 仅防随机损坏；SQLite 官方"does not guarantee that the page data is correct"；RocksDB 默认 crc32c、可选 xxHash64/xxh3（均非密码学）；文件身份用 SST unique id+MANIFEST 比对（verify_sst_unique_id_in_manifest 默认 true，7.3 起）；密码学哈希做文件身份未见公开实践。→ 本分支 CRC 边界声明诚实；**文件身份仅名/号/大小，弱于 RocksDB unique id**，PDF 5.2 建议的更强身份验证可列后续（涉及格式变更需裁决②）。
8. **Checkpoint 原子发布**：RocksDB 现行实现＝清理并创建 `<dir>.tmp` 暂存→DisableFileDeletions→全部就位后 RenameFile 到最终名→目录 fsync（kDirRenamed）→失败 CleanStagingDirectory 全量清理；目标目录必须不存在；同文件系统硬链接 SST 否则复制。错误实践：直写最终目录留半成品孤儿（SPARK-42353）。→ **CP-D3 落后于 RocksDB 现行实践**，tmp+rename 方案有成熟参照，建议批准实施。

**综合判断**：本分支"WAL Sync 后再 MANIFEST 提交 durable boundary、失败即 fail-closed"与主流演进同向（RocksDB 建议生产开启 WAL 跟踪、paranoid_checks 默认 true、PG/InnoDB/WiredTiger fsync 失败即崩溃重启），且比 RocksDB 默认更严格；代价（每写多一轮元数据持久化、更高拒开/停写概率）有官方定性佐证但**无统一公开基准数字**，必须自测量化。

来源：
- https://github.com/facebook/rocksdb/wiki/Track-WAL-in-MANIFEST
- https://raw.githubusercontent.com/facebook/rocksdb/main/include/rocksdb/options.h
- https://github.com/facebook/rocksdb/wiki/WritePrepared-Transactions
- https://www.sqlite.org/wal.html
- https://www.sqlite.org/atomiccommit.html
- https://avi.im/blag/2025/sqlite-fsync/
- https://man7.org/linux/man-pages/man2/fsync.2.html
- https://wiki.postgresql.org/wiki/Fsync_Errors
- https://lwn.net/Articles/752063/
- https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-flushfilebuffers
- https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-movefileexa
- https://learn.microsoft.com/en-us/answers/questions/6043125/windows-ntfs-supported-user-mode-directory-flush-a
- https://devblogs.microsoft.com/oldnewthing/20170510-00/?p=95505
- https://github.com/axboe/liburing/discussions/608
- https://manpages.debian.org/testing/liburing-dev/io_uring_cancelation.7.en.html
- https://raw.githubusercontent.com/google/leveldb/main/doc/log_format.md
- https://github.com/facebook/rocksdb/wiki/Checkpoints
- https://raw.githubusercontent.com/facebook/rocksdb/main/utilities/checkpoint/checkpoint_impl.cc
- https://issues.apache.org/jira/browse/SPARK-42353
- https://github.com/jefferyliangmh/lsm-tree/actions/runs/49731558779 （CI Run #1265）

---

## 8. 合并条件评估（逐项门禁）

| 门禁 | 状态 | 依据 |
|---|---|---|
| 技术路线正确、与主流实践同向 | ✅ 满足 | §7；PDF 六核心问题的机制均已落地 |
| 核心正确性机制有确定性测试支撑 | ✅ 大体满足 | WAL 51 case、MANIFEST 47 case、Checkpoint 14 case、data_integrity 独立模型+真崩溃、TSan 子集、注入命中门禁 |
| 当前 HEAD 全量构建+回归通过 | ✅ 满足 | Run #1265 三作业 success（本轮直接核验，取代 PDF"CI 进行中"与台账"仅本地 Linux"） |
| 无已知 P0 正确性/内存安全缺陷 | ❌ 未满足 | WAL-D1（确认）、WR-D2/D3（疑似但违反 liburing 公开契约）、CP-D1（确认契约违背）、SST-D1（API 承诺不符） |
| 协议/文档与实现一致（规则 11） | ❌ 未满足 | WAL-D2 协议冲突；§6.2 矛盾/滞后清单；注释失同步十余处 |
| API 兼容承诺清晰 | ⚠️ 部分 | 除 WAL::Reset() 无参语义破坏（已文档化）外纯增量；WR-D1 弱读己之写未显著声明；db.h:340 锚点承诺失实 |
| 新增功能有测试 | ❌ 未满足 | Merge/DeleteRange 按批 sync 重载（af939bf）无专项测试 |
| 性能代价可评估（实用性） | ❌ 未满足 | 双 Sync 无量化基准；CI A/B 仅 sync=0；无数值归档 |
| 重大改变已征询用户（规则 12） | ⚠️ 待办 | §6.4 六项裁决事项 |
| 掉电级/二次崩溃证据 | ❌ 未满足（可列 P1） | 进程级崩溃已真，掉电未验；MANIFEST 修复/Reset/checkpoint 中途二次崩溃缺 |
| 台账 14 包全部关闭 | ❌ 未满足 | 全部 OPEN；但台账是审查进度记录，建议以"P0 缺陷清零+关键矩阵闭环"为实际门禁，台账同步回填 |

**结论：有条件可合并。** 完成 §9.1 P0 清单 + §9.3 裁决后可合并；P1 项合并后跟踪不阻塞（除非用户要求更高门禁）。

---

## 9. 需要补全的正确性重构清单

### 9.1 P0 —— 合并前必须完成

1. **修复 WAL-D1 序号空洞毒化恢复**：CAS 编码失败/普通 Append 失败路径与异常路径对齐（置 sticky 冻结、保留 WAL、要求重开），或经用户批准引入"已登记空洞"恢复协议；补 OOM 注入测试（编码失败→后续写确认→崩溃→重开行为断言）。
2. **修复 WR-D2 io_uring 错误路径**：Wait 失败后不得让调用方释放仍在飞的 buffer——继续收割全部 CQE（或标记 ring 永久失效+安全回退），复位 mode_；补 wait 失败注入测试。
3. **修复 WR-D3 回退线程创建守卫**：ThreadPoolFallback emplace_back 包 try/catch，失败回退 inline pread（参照 compaction.cpp:1185-1208 既有模式）。
4. **修复 CP-D1 subcompaction 部分失败清理**：RunSubcompaction 失败时清理全部已成功段输出+清空 outputs，兑现 compaction.h:181 契约；补部分段失败注入测试。
5. **裁决并处置 WAL-D2 legacy 升级冲突**：按用户裁决实现显式迁移 API 或修订协议文档；补 COMPAT-01 验证（legacy 最高段丢失不可证的边界声明、旧二进制拒开行为测试）。
6. **修复 SST-D1 VerifyIntegrity 锚点复核**：OK 路径也复核 pinned MANIFEST/WAL 锚点（或修订 db.h:340 承诺）；补"扫描期间 MANIFEST 追加"注入测试。
7. **补 Merge/DeleteRange 按批 sync 重载测试**（af939bf 新增功能，test_write_options 扩展）。
8. **双 Sync 性能量化基准**：单写者 sync=true 的 WAL-only vs WAL+MANIFEST A/B（延迟/P99/P999/吞吐/MANIFEST 增长），归档数值；CI A/B 增加 sync=1 轮次。这是实用性门禁，不改协议。
9. **注释/文档同步批量修正（规则 11）**：§6.2 清单全部（db.h:340、sstable.h:63-71、version_set.cpp:938-947/1268-1269、version_edit.h:11、compaction.h:181、env.h:51/138、env_posix.cpp:361-362、env_win.cpp:176/581-582/656-657 死代码、test_model_consistency.cpp:58-59、db.cpp:1943-1965、协议:50/125 矛盾、台账 R-13/R-15 总表、测试索引 case33-38/22、P0-实施进度.md:22、兼容矩阵:11、CMakePresets 大小写与显示名）。
10. **WR-D1 读己之写语义文档化**：在 db.h/README 显著声明"并发写下已确认写可能短暂不可见（连续完成水位语义）"，并给出静止后保证；是否升级强保证由用户裁决（§6.4⑤）。
11. **台账回填当前 HEAD 证据**：Run #1265 三平台全绿、af939bf kRecovery/kReadPath、WAL case46-51/MANIFEST case46/47 入矩阵；修正矩阵:130 过时声明。

### 9.2 P1 —— 合并后跟踪（不阻塞，建议排期）

- **崩溃矩阵扩展**：crash_worker 增加 checkpoint 创建中途、Reset 中途/kCreate-uncertain、MANIFEST 修复中途、compaction 输出中途的真实 kill 模式；二次崩溃（恢复中再崩）注入。
- **掉电级验证**：Linux 云端环境 fsync 乱序/页缓存丢弃模拟（dm-flakey/dm-log-writes 或等效），Windows 真实重启矩阵；明确"进程级崩溃≠掉电"边界。
- **CI 门禁补全**：ASan/UBSan 作业；TSan 扩面至全并发测试；linux_sanitizers.sh 去掉 halt_on_error=0/`|| true`；ci_linux_local.sh 改为每次全量清理（规则 9）；A/B 数值归档。
- **乱序 Sync 回调确定性注入**（同段/跨段/跨代/切换与 FinalSync/快照重写交错）。
- **线性化历史检查器**（记录调用/返回时间+参数+结果，验证存在合法串行序）；覆盖 WR-D1 空洞期语义。
- **后台错误 sticky 传播**（WR-D6）：普通 flush/compaction I/O 错误进入 DB 拒写状态而非仅日志重试。
- **CP-D2 异常路径清理**、Filter 异常通道、旧 SST 删除失败注入、中途析构/多任务提交竞态测试。
- **Windows 持久性能力分级 API**（D0-D3 或等效），运行期可查询；macOS F_FULLFSYNC；删除后 SyncDir 权衡文档化；FileExists 权限错误契约（PL-D3）、目录枚举错误传播（PL-D4，需注入测试证实/证伪漏段风险）。
- **故障注入可信度增强**（PDF 十五节）：目标文件存在预检、字节变化断言、PRODUCT_FAIL/FIXTURE_FAIL/ENV_FAIL/INDETERMINATE/INCOMPLETE 结果分类。
- **VerifyIntegrity 报告补全**：扫描字节数、Version 标识、第一错误字节偏移、超时/中断机制（SST-D2）。
- **SST 注入样本补全**：restart/shared/InternalKey/解压长度/数据块 CRC 合法结构非法/整体截断替换/RangeTombstone-only/极值 seq/多版本跨块；开库期 SST max-seq vs LastSequence 校验。
- **MF-D1 孤儿 MANIFEST 清理**（Recover 或延迟回收兑现注释）；MF-D3 伪造 Delete 拒绝策略评估。
- **CP-D4 meta 分布优化**（L1 区间重叠/二分退化）；反向迭代功能（按需）；DrainCas/SetBaseSeq 守卫（WR-D4/D5）。
- **更强 SST 文件身份**（unique id 类，涉及格式变更需裁决②）。

### 9.3 需用户裁决（重大改变，规则 12）

见 §6.4 表：①检查点原子发布 ②SST 格式增强 ③WAL tracking 降级 ④legacy 迁移口径 ⑤读己之写语义升级 ⑥合并 master 本身。其中①④与 P0 清单直接相关，建议优先裁决；③按 PDF 建议先完成正确性闭环+基准再议。

---

## 10. 审查边界与未验证项（诚实声明）

1. 未执行本地全量清理重编译；编译证据来自远程 CI（全新 checkout 全量构建）。Linux 实测按项目流程由用户远程同步自行完成。
2. 掉电级行为、真实设备 Flush 契约、网络文件系统/容器环境：未验证（软件无法证明谎报 Flush 的硬件，PDF 十一节结论成立）。
3. PL-D4 目录枚举错误漏 WAL 段：理论风险，未注入证实。
4. WR-D2/D3 为静态代码审查+公开契约对照得出的疑似缺陷，未运行时复现（io_uring 路径需 Linux 环境）。
5. RESOURCE-01（R-12/R-17）OOM 全提交阶段覆盖：未逐项验证。
6. 台账 14 包的"审查完成"勾选：本轮完成了代码/测试/文档/CI/外部实践的证据核对，但**不等于**51 项台账全部关闭；形式化逐行证明与线性化检查不在本轮范围。
7. 本轮未修改代码、未提交、未合并；所有修复建议仅供裁决，不代实施。

---

## 附录：关键证据索引（文件:行号）

- WAL 发布/冻结：wal.cpp:1497-1584、1557-1573、1386-1392、1630-1638、1863-1869、690-706、1614-1623、1844-1847、656-661、225-242、1626-1628、1462-1469、1911-2024、2028-2031、433-435、712、472/485
- DB 接线/恢复：db.cpp:410-448、700-717、362-374、894-897、997-1021、421-422、2608-2620、2897-2932、3119-3139、1423-1426、1531-1546、1516、1695-1709、1186-1205、1463-1475、1724-1755、1879-1891、2307-2316、1104-1151、3330-3335、5171-5172、4150-4274、4194/4289、4242-4254、4206-4212、4139、4485-4788、4797-4903、4955、5065-5068、5079、4948-4950、5012-5018、1303-1333、1305、2769-2791、3961-3985、4007-4011、4013-4021、3875、3050-3066、664-750、741-747、736-742、2702-2721、1943-1965
- MANIFEST：version_set.cpp:96-227、680-710、729-748、754-784、839-849、905-917、938-947、957-978、985-1046、1050-1121、1142-1151、1211-1237、1263-1269、1306-1318、1344-1374、1398-1421、1502-1507、1535-1547、259-295；version_edit.cpp:48-63、169-198、225-268、270
- SST：sstable.cpp:1827-1862、1864-1915、1917-1949、1971-1999、2011、2030-2034、2065-2074、2098-2204、2110-2120、2164-2202、1021-1032、1586-1614；block.cpp:182-229；meta_block.h:215-256；sstable.h:63-71
- 并发：rcu.h:139-145、167-204、269-290、334-345；mpsc_queue.h:174-179；atomic128.h:201-211；thread_pool.cpp:22-37；db_iterator.cpp:126-160、254-277；read_primitive.h:52-124；meta_query.h:98-115；write_primitive.h:39-48；memtable.h:107-114
- 压缩：compaction.cpp:686-689、715-724、775-801、794-801、1033、1185-1220、1277-1288、1326-1333、1356、1506-1527；compaction.h:181
- 平台/异步：env_win.cpp:173、523-528、581-590、630、649-672、656-657、744-756；env_posix.cpp:130-137、271-275、336-343、361-371；env.h:51/97-100/115/138；async_io_uring.cpp:100-229；async_io_win.cpp:129-155
- 测试/CI：test_wal_recovery.cpp（51 case，索引:10-59）；test_manifest_recovery.cpp（47 case，:332）；test_data_integrity.cpp:96-111/116-189/274-340/347-453/599-688/1046-1096/1795-2128/2314-2476/2773-2817；test_checkpoint.cpp（14 case）；test_crash.cpp:201-202/224-226/341-347；crash_worker.cpp:285/346/389；test_support.h:273/290；test_snapshot.cpp:626-710；test_value_type_semantics.cpp Test4/6/7；ci.yml:62-63/76-105；CMakeLists.txt:405；ci_linux_local.sh:44-48/63-71；linux_sanitizers.sh:45-49；CMakePresets.json:11/38/104/106/122/124
- 文档：正确性审查台账.md:79-96/818-835/938-979/1071-1188/1195；正确性重构14项执行矩阵.md:44-61/95/123-131/154/162-186；WAL代际元数据与Reset事务化协议.md:50/65-68/107/125/139/184-191/195/206/252-268；B4检查点实施笔记.md；API兼容承诺与磁盘格式兼容矩阵.md:11/§2.4；正确性全面审查报告-2026-12-15.md:9/327/375/565/621

（报告完）
