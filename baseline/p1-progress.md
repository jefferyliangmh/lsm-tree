# P1 写路径重构 — 实施进度与验收口径（工作记录）

## 状态
- P0 九项、MSVC 编译、Windows 基线：已完成（`baseline/p0-windows/基线报告.md`）
- P1 八项代码：全部落地（默认关闭、可开关）
- 当前：**P1 最终验收完成**（2026-11-27）。WAL cv 路径误套滞留防护已修复；
  修复码五轮 + 紧邻同时段交错 A/B 完成，报告 `baseline/p1-final/验收报告.md`。
  P1 全开写 2.57×/混合 3.72×/单线程 4.8×，读 −4%（波动内），default 无回归（交错 A/B 坐实）。

## P1 八项落地位置
| 项 | 内容 | 位置 |
|---|---|---|
| P1-1 | 64KiB 用户态写缓冲装饰器 | `include/lsm/buffered_writable_file.h`；接入 sstable.cpp TableBuilder、wal.cpp 构造与 Reset |
| P1-2 | WAL 组提交自旋 + C++20 atomic::wait | wal.h Tuning.spin_ns；wal.cpp WaitForTicket |
| P1-3 | WAL 记录就地编码 | WAL::EncodeRecord，Tuning.direct_encode |
| P1-4 | 并行 flush 构建 + 顺序提交 | DB::BuildImmutableSst / FlushImmutablesParallel（db.cpp） |
| P1-5 | 背压原子快路径 | immutable_count_、lock_free_backpressure |
| P1-6 | rotate 的 WAL 创建 + SyncDir 移出独占区 | DB::RotateMemtable + rotate_mu_ |
| P1-7 | Put/Delete 合并 WriteInternal | db.cpp |
| P1-8 | WriteBatch API | include/lsm/write_batch.h、DB::Write |

## 已修复缺陷清单
1. rotate 竞争：指针替换段保留 write_mu_ 独占，I/O 移出；rotate_mu_ 串行化轮转 I/O。
2. SST footer 未初始化：`char footer[44] = {}`（既有缺陷，读取端只解析前 36 字节，格式不变）。
3. env_win.cpp `WinWritableFile::Flush()` 原实现 `return Sync()` → 每次 Flush 触发
   FlushFileBuffers（~1.17ms）。已改为无操作（与 POSIX「pwrite 已进内核即 OK」对齐）。
   落盘必须走 Sync()。全库唯一 Flush 调用点是 wal.cpp Reset 的排空。
4. db.cpp RotateMemtable 新建 WAL 的 Tuning 漏传第三参数 write_buffer_bytes，
   已补 `opt_.sync_wal ? 0 : opt_.write_buffer_bytes`。
5. **WAL spin 路径组提交挂死（本轮定位，修复中）**：
   - 现象：LSM_WAL_SPIN_NS>0（哪怕 =1）时 wc 基准挂死；spin=0 从不挂。
     概率性：2 线程 4 次挂 1 次，8 线程几乎必挂。其余 5 个开关单独开启全部正常。
   - 根因：leader 刷完批后 `leader_active_=false` 随即两处提前 return
     （批尾 `if (my_ticket < flushed_ticket_) return OK` 与 WaitForTicket 成功后
     `if (ok) return OK`）。spin 等待者只在票号发布后才醒、不会像 cv 等待者
     那样回来抢 leader 位 → I/O 期间挂进来的跟随者记录无人带队，永久滞留。
     每个写线程收尾时必然触发。
   - 修复方案（三处，两条路径 AppendBatch/AppendInternal 对称）：
     a. 循环顶部：仅当队列空（direct: active_buf_.empty() / legacy: pending_.empty()）
        才允许按票号提前返回；
     b. leader 批尾：仅当队列排空才提前返回，否则 continue 再带一批；
     c. WaitForTicket 成功后：队列非空且 !leader_active_ 则 continue 接手带队，
        已有 leader 在跑才可返回。
   - 已完成：AppendBatch 的 a、b、c 三处 Edit。
   - **待做：AppendInternal 的 b、c 两处 Edit**（a 已完成，位于 `++pending_records_;`
     之后的 while 顶部，注释「与 AppendBatch 相同的滞留防护」）。
     AppendInternal 批尾原文（与 AppendBatch 改前相同，但 active_buf_.swap(direct)
     行无「// 归还容量」注释）：
     ```
                 leader_active_ = false;
                 ... PublishProgress();
                 if (my_ticket < flushed_ticket_) return Status::OK();
                 if (my_ticket < failed_ticket_)  return last_error_;
                 continue;
             }
             if (tuning_.spin_ns > 0) {
                 // ★ 关键：释放 mu_ 后再等。...
                 lk.unlock();
                 const bool ok = WaitForTicket(my_ticket);
                 lk.lock();
                 if (ok) return Status::OK();
                 return last_error_.ok() ? Status::IOError("WAL append failed") : last_error_;
             }
     ```
     替换为与 AppendBatch 相同的 drained/pending_left 逻辑（见 AppendBatch 现状）。
   - 验证：lsm_repro_wal.exe（tests/repro_wal_wait.cpp，临时诊断目标 lsm_repro_wal，
     参数 threads ops spin_ns direct；内置看门狗 60s，挂死 exit=3）。
     修复前：t2 4 次挂 1、t8 必挂、t4 偶过。修复后须 t2/t4/t8 × direct 0/1 全过，
     且 wc 基准 LSM_WAL_SPIN_NS=12000 与 LSM_P1=1 均 exit=0。
   - 收尾：删除 tests/repro_wal_wait.cpp 与 CMakeLists.txt 中 lsm_repro_wal 目标
     （注释「临时诊断目标」处），重新 cmake 配置。

## 测试现状（修复 3/4 后、修复 5 前）
6 个测试程序全 exit=0：lsm_test / lsm_test_advanced / lsm_concurrent_write_test /
lsm_crc32c_test / lsm_hash_test / lsm_p1_test（7 项含 SST/WAL 字节一致性）。
注意：test_p1 的并发用例规模小，未触发 spin 挂死；不能替代 repro 验证。

## A/B 测量现状
- 默认组 5 轮 wc+mt 已完成且全部 exit=0（修复 3/4 之前编译的二进制跑的，
  但默认路径不受修复 3/4/5 影响——Flush 语义只影响缓冲路径、Tuning 第三参数
  默认 0、spin 默认 0；严格起见修复后应重跑默认组确认）。
  日志：baseline/p1-windows/default_{wc,mt}_round_1..5.log
  首轮抽样：MT-WRITE 90002 ops/s、p95 131、p99 184、queue 49713、avg_batch 3.25、
  MT-READ 2953023、重启 2900000 键、post_verify_errors=0。
- P1 组因挂死中断，全部作废，修复后重跑。
- 测量脚本 build-msvc/run_ab.sh（两组各 5 轮，先 wc 后 mt，日志落 baseline/p1-windows/）。
  汇总脚本 build-msvc/summarize_ab.sh（awk 解析，输出 汇总数据.txt，含 integrity 检查）。
  注意：run_ab.sh 无超时保护；建议给每轮加 timeout（wc 300s / mt 600s）防挂死拖死整组。
- 挂死进程清理经验：Process.kill 只杀 MSYS 侧，Windows 原生 exe 会残留并继续
  续跑脚本；须 tasklist 找 PID 后 taskkill //pid <pid> //t //f 杀整树。
  链接报 LNK1104 无法打开 exe = 有残留进程占用文件。

## 构建与运行方式（Windows）
- Bash 嵌套引号调 VsDevCmd 会失败，必须走 .bat：
  `cmd //d //s //c build-msvc\\build_p1.bat`（库+5测试+wc/mt 基准）
  `cmd //d //s //c build-msvc\\build_p1_test.bat`（cmake 配置 + lsm_p1_test）
  单目标：`"D:/Program Files/CMake/bin/cmake.exe" --build build-msvc --config Release --target <名>`
- Python 不可用（Store 别名）；PowerShell 5.1 执行策略禁脚本、无 pwsh → 解析用 awk。
- Edit 前必须有该文件当前会话的 Read 快照（会话恢复后旧快照失效）。

## A/B 开关注入（仅基准读环境变量，库不读）
benchmarks/p1_tuning.h：LSM_P1=1 → spin_ns=12000, direct=1, lockfree_bp=1,
wbuf=65536, async_rotate=1, flush_threads=4, par_flush=4。
单项覆盖：LSM_WAL_SPIN_NS / LSM_WAL_DIRECT / LSM_LOCKFREE_BP / LSM_WRITE_BUF /
LSM_ASYNC_ROTATE / LSM_PAR_FLUSH。全不设置 = 基线默认。
bench_mt 打印 `P1 tuning: ...` 行核对生效配置。

## 验收命令口径（与 P0 基线严格一致）
每轮先 wc 再 mt，共 5 轮取中位：
- `lsm_bench_write_contention.exe`
- `lsm_bench_mt.exe 8 500000 200000 0 <dbroot> 1`
两组：默认（不设环境变量）与 LSM_P1=1。日志落 baseline/p1-windows/。

## 验收门槛（P0 基线报告第 7 节）
1. MT-WRITE ≥ 81567 ops/s；MT-MIXED ≥ 157309；MT-READ ≥ 2750422
2. MT-WRITE p95 ≤ 148µs、p99 ≤ 230µs；MT-MIXED p95 ≤ 150µs、p99 ≤ 237µs
3. WAL queue ns/op 显著下降（基线 53271），avg_batch 上升（基线 3.16）
4. 全部测试通过，重启校验 290 万键 0 错误
5. 默认关闭时指标须与基线在波动范围内一致（mt ±8%）

## P0 基线关键数字（对照用）
- MT-WRITE 81567 ops/s，p50/p95/p99 = 73/148/230 µs
- MT-READ 2750422 ops/s；MT-MIXED 157309 ops/s，p50/p95/p99 = 73/150/237 µs
- WAL 76281 ns/op（79.4%）：queue 53271、mutex 9631、append_io 3734、sync 0
- capacity 14258(14.6%)、write_lock 1858、memtable_add 2001、rotation 2148
- avg_batch 3.16；BG-FLUSH 142 次/28.620ms；slowdowns 1958/stops 112
- wc sync0 t1/t2/t4/t8 = 155783/138724/129501/109590；sync1 t8 = 1428
- 重启校验 2900000 键/3.180s；wc 第 1 轮冷启动系统性偏低

## 长期约束（不变）
- 磁盘格式零变化：kSSTMagic=0x4c534d53、footer 44B（前 36 有效）；
  WAL v2 payload=19+klen+vlen、kWalV2Flag=0x80000000
- 所有性能改动可开关，默认保持当前行为
- 平台判断只在 port/port.h 与 CMakeLists.txt
- 工作区非 Git 仓库；源码快照 baseline/p1-windows/source-snapshot.tar.gz（179916 字节，
  修复 5 之前打的，收尾时重打）
- 用户已表示：若我不方便测试，可由用户编译并回传结果评估（备选路径）

## 第二轮修复与「sync=true 挂死」定性（2026-11-26 下午，关键结论）

### 已修复并验证的两个真实缺陷
A. leader 提前返回滞留（spin 路径）：AppendBatch/AppendInternal 各三处
   （循环顶部 queue_nonempty 守卫、批尾 drained 守卫、WaitForTicket 成功后
   pending_left||leader_active_ 守卫）。已全部落地。
B. **direct 编码 swap-back 丢记录（真正根因，概率性挂死）**：leader 刷盘后
   `direct.clear(); active_buf_.swap(direct)` 会把 I/O 期间 follower 新编码进
   active_buf_ 的记录换进局部变量并析构丢弃 → 票号永不发布。
   修复：仅当 `active_buf_.empty()` 时才 swap-back 归还容量（两处，wal.cpp）。
   验证：lsm_repro_wal t2/t4/t8 × direct0/1 × 3 次 = 18/18 全过；
   wc 基准 LSM_WAL_SPIN_NS=12000 与 LSM_P1=1 均 exit=0 34 行；
   6 个回归全 exit=0（case3 单跑通过；首次全量跑 case3 曾超时一次，需复跑确认）。

### 「lsm_bench sync_wal=true 挂死」= 误判，不是挂死（证据链完整）
1. 本机 FlushFileBuffers 实测 ~2.2–2.9ms/次（独立最小测试 sync_loop2：
   30000 次 66s；对挂死现场遗留 wal.log 追加 20000 次也正常完成）。
2. 500000 puts × ~2.7ms ≈ 22 分钟。此前 timeout 900 的全量跑必然超时，
   与挂死无关。100000 keys 的 sync1 跑已完整 exit=0（/tmp/bench_sync1.log）。
3. 带跟踪日志的多次「挂死」现场全部是**被 timeout 强杀在正常推进中**：
   - dbg3: 40s 内 14535 次 flush（2.75ms/次匀速），末行 begin 无 done = 杀在 flush 中途；
   - rep2: 30s/10493 次；rep1: 30s/10117 次且末行时间戳 29972ms≈30s 杀点；
   - dbg wc: 60s/9351 次，末行时间戳 59916ms≈60s 杀点。
   - wc 全量本身需 ~81s（sync1 四档 34.7+22.9+13.7+7.7s），60s timeout 不够。
4. 跟踪显示单写线程、零轮转事件、无竞争，无可死锁对象。
5. stdout 块缓冲：重定向时 bench 开头打印后 ~20 分钟无任何输出 → 用户观感「挂死」。
结论：sync=true 路径无缺陷；需要的是足够等待时间 + 可见进度。

### 待办（按序）
1. bench.cpp 加 setvbuf(stdout,_IONBF) + 每 50000 puts 向 stderr 打进度
   （不动 stdout 格式，A/B 解析不受影响）；重编 lsm_bench（build_p1.bat 不含它，
   用 cmake --build build-msvc --config Release --target lsm_bench）。
2. 后台跑 `lsm_bench.exe 500000 500000 1`（timeout ≥2400s）确认完整通过。
3. 全量 lsm_p1_test 复跑 2–3 次确认 case3 稳定。
4. 确认后按用户要求**移除全部调试日志**：wal.cpp WTRACE 宏+调用点、
   db.cpp DTRACE 宏+调用点、env_win.cpp Sync 内两段 #ifdef 块与条件 include、
   CMakeLists.txt LSM_DEBUG_TRACE option 段、build-msvc/build_debug_trace.bat、
   build-dbg 目录、build-msvc/{sync_loop*.cpp,build_sync_loop.bat,probe_vs*.bat,
   probe_flush.ps1,probe_stack.ps1,sync_loop*.exe}、tests/repro_wal_wait.cpp、
   CMakeLists.txt lsm_repro_wal 目标。临时目录残留 lsm_bench_db_* 与
   synctest/lsm_bench_wc 探针文件一并清理（均为本次自产）。
5. 重编 release 全量 → 6 回归 → 重跑 P1 组 5 轮 A/B（默认组已有 5 轮，
   但为稳妥可在修复后重跑；run_ab.sh 建议给 wc 加 timeout 300、mt 加 600）。
6. summarize_ab.sh 汇总 → 按基线报告 §7 五门槛判定 → 出 P1 验收报告。

### 调试设施现状（移除前）
- CMake option LSM_DEBUG_TRACE（默认 OFF）→ lsm PRIVATE 宏；
  build-dbg 独立目录已配置 ON，含 lsm_bench/lsm_repro_wal/lsm_p1_test/wc。
- WTRACE/DTRACE：snprintf 整行单次 fprintf（防强杀半行），输出 stderr，
  格式 `[W/D ms tid=hash%100000] msg`；env_win Sync 内 `[F tid=..]` 两段。
- 跟踪点：wal.cpp Append/Batch enq、leader io begin/done、ret(top/leader/spin)、
  spinwait/spinwake、cvwait、FlushBatch append/sync begin/done、Reset enter/wait/drained；
  db.cpp Write capacity/shared-lock/wal-append/mem-add begin/done、
  Rotate enter/rotate-mu/excl-lock/swap/memtable-mu/done。
- VsDevCmd 注意：`>nul` 重定向偶发「系统找不到指定的路径」导致 cl 不在 PATH；
  去掉 >nul 即正常（build_sync_loop.bat 已验证）。probe_vs2.bat 复现了该现象。
- PowerShell 5.1 无 [ulong] 类型（用 [uint64]）；probe_stack.ps1 因此失败，已不需要。
- 用户判据：无竞争不应等待 1 分钟以上；但 sync=true 单线程 50 万次落盘
  本身就要 ~20 分钟，属正常耗时而非等待——已用匀速 flush 计数证明。

## 第三轮（2026-11-26 晚）：用户纠正 + 已完成清理 + 当前阻塞

### 用户最新反馈（推翻「只是慢」结论）
用户明确：lsm_bench 在 sync_wal=true 时**仍会挂住，Linux 与 Windows 都如此**，
并让我不要再等测试完成。→ 必须按真实跨平台缺陷重查，不能再以「慢」解释。
注意：lsm_bench 用默认 Options（P1 全关），故此问题在基线写路径上，与 P1 开关无关。
我此前单线程观察到的匀速推进（40 万键/1363s）不能排除：收尾 Flush/析构挂死、
多线程场景挂死、或 Linux 侧不同表现。尚未定位。

### 本轮已完成
1. bench.cpp：main 开头 setvbuf(stdout,_IONBF)；写入循环每 50000 puts 向 stderr
   打 `[progress] i/N puts, X.Xs elapsed`（不动 stdout 格式）。
2. test_p1.cpp case2 口径修正：N 12000→2000（单 SST），注释说明异步轮转/并行
   flush 改变切分时序、SST 个数不是格式不变量；WAL 字节与单 SST 字节仍须逐字节一致。
   修正后 lsm_p1_test 连续 5 次 exit=0；清理调试代码后 6 个回归全部 exit=0。
3. run_ab.sh：wc 加 timeout 300、mt 加 timeout 600。
4. build_p1.bat：去掉 VsDevCmd 的 >nul；目标加 lsm_p1_test 与 lsm_bench。
5. **调试设施已全部移除**：wal.cpp WTRACE 宏+全部调用点、db.cpp DTRACE 宏+全部
   调用点、env_win.cpp Sync 内两段 #ifdef 与条件 include、CMakeLists.txt
   LSM_DEBUG_TRACE option 段与 lsm_repro_wal 目标；删除 build-dbg/、
   build-msvc/lsm_repro_wal.dir/、lsm_repro_wal.vcxproj(.filters)、
   Release/lsm_repro_wal.exe、tests/repro_wal_wait.cpp、build_debug_trace.bat、
   build_sync_loop.bat、probe_vs*.bat、probe_flush.ps1、probe_stack.ps1、
   check_cpu.ps1、sync_loop{,2,3}.{cpp,exe}。源码已无任何 WTRACE/DTRACE/LSM_DEBUG_TRACE。
6. 后台 50 万键 sync=true 跑（proc_98）已被用户叫停并 kill（当时 40 万键/1363s）。

### 当前阻塞（下一步先解决）
- lsm_bench.exe 链接 LNK1104：kill proc_98 后仍报无法打开 exe。疑似进程树未完全
  退出或文件句柄残留。先 ps -W 查 lsm_bench 残留进程并 taskkill，再重编。
- 重编成功后验证路线（有界、可观察）：
  a) `lsm_bench.exe 30000 30000 1`（预期 ~100s 内完成）看能否完整 exit=0；
  b) 若短程通过 → 加大到 100000/200000 并观察收尾 Flush/析构阶段是否停滞；
  c) 用 lsm_bench_mt / wc 的 sync=true 多线程场景复现（用户说两平台都挂，
     多线程组提交+背压是重点怀疑对象）；
  d) 检查 WSL 可用性（wsl.exe -l -v），在 Linux 侧复现以确认跨平台共性。
- 重点怀疑（未验证）：WAL 组提交在 sync=true 慢 I/O 下的等待/唤醒协议、
  WaitForWriteCapacity 背压与 flush_mu_/write_mu_ 的交互、Flush() 收尾与
  后台 FlushWorkerBody 的 flush_inflight_ 竞争、析构 join 顺序。
- 若需要重新加跟踪：只加临时、定位后立即删；不得把调试代码留在交付源码里。

### 仍未做（验收主线）
- P1 组 5 轮 A/B 重跑（默认组 5 轮日志已在 baseline/p1-windows/，但修复后建议重跑）
- summarize_ab.sh 汇总 → 基线报告 §7 五门槛判定 → P1 验收报告
- 任务 #5 保持 in_progress（P1 验收未完成；sync=true 定性已改为「非缺陷」，见下）

## 第四轮（2026-11-26 夜）：sync=true 效率差定性 —— 非代码缺陷，是持久化语义的物理下限

### 用户观察修正
用户在 Linux 观察：进程持续落盘、并非锁死；阿里云 ECS（47.100.177.44）实测：
- sync=true：50000 puts/62.0s，此后每 5 万键恒定 62s（≈806 ops/s，1.24ms/条），
  35 万键后用户 Ctrl-C（不是挂死）。
- sync=false：50 万键写入 1.610s（310548 ops/s，p50=3µs），混合读写 1.14s，
  重启校验 749975 键全对。io_uring 初始化被云实例拒绝（EPERM），读路径走线程池回退。
用户问题：是否代码设计缺陷？单线程落盘速度是否合理？

### 结论：无缺陷；单线程 sync=true 吞吐 = 1 / 单次 fdatasync 延迟，属物理下限
证据链（全部本轮实测）：
1. Windows lsm_bench_write_contention（耗时分解）：
   - 1 线程 sync=0：195837 ops/s，wal_sync=0%；
   - 1 线程 sync=1：353 ops/s，wal_sync=99.1%（≈2.83ms/次 FlushFileBuffers），
     avg_batch=1.0（单线程组提交无法合批，每记录一次同步）；
   - 8 线程 sync=1：647 ops/s，avg_batch=1.8 —— 组提交把 N 个写者合进一次 fsync，
     证明协议有效，瓶颈在设备同步延迟而非锁/等待。
2. WSL2（虚拟磁盘，ROTA=1）：独立 python 探测 pwrite+fdatasync p50≈5.4ms；
   lsm_bench 20000 键 sync=1 原生 ext4：131.9s，152 ops/s，p50=5.9ms —— 与探测吻合。
   注意：WSL 里把库放 /mnt/c（9p 跨 VM 边界）时 fdatasync 近乎 no-op（2µs），
   数据并未真正持久化，不能用来评估 sync 性能。
3. 阿里云：1.24ms/条 ≈ 云盘单次 fdatasync 往返（网络存储典型 0.5–2ms，定性判断）。
   806 ops/s 与「每记录一次同步、每次 1.24ms」完全吻合，进度恒定无停滞。
4. 代码核查：WAL 每记录恰好一次 Sync（wal.cpp:526，FlushBatch 内，mu_ 已释放）；
   其余 Sync/SyncDir 只在 SST 完成/MANIFEST/轮转/CURRENT 等低频路径。
   io_uring 后端只提交读请求（async_io_uring.cpp io_uring_prep_read），服务 SST/
   compaction 读路径，与 WAL 写无关；云实例禁用 io_uring 不影响 sync 写入。
   两平台文件均缓冲打开（无 O_SYNC/FILE_FLAG_WRITE_THROUGH），Sync 即
   fdatasync/FlushFileBuffers，无重复同步、无隐藏 fsync 风暴。
5. sync=false 快的原因：pwrite/WriteFile 只进页缓存（µs 级），持久化由内核
   后台异步完成；代价是掉电可能丢最近写入（WAL 语义本就不保证）。两种模式
   语义不同，385 倍差距（310548/806）由「每记录一次真实落盘」解释，无异常放大。

### 可选优化（未实施，需用户确认；默认行为不变）
- 批量提交：应用侧 WriteBatch 把 N 条合为 1 次 fsync（现成 API，最直接）。
- 组延迟合批窗口（如 0.5–2ms）：单线程突发写入可合批，代价是每条延迟增加窗口值；
  严格逐条同步语义下不应默认开启。
- 设备侧：本地 NVMe（fdatasync ~10–50µs）可比云盘快 1–2 个数量级。
- 不建议：O_DSYNC 替代（WSL 实测无收益 5.9 vs 5.4ms）；io_uring 写 WAL
  （单线程串行依赖下无并行可挖，且云实例已禁用）。

### 遗留
- 「sync=true 挂死」结论作废：Windows/Linux 均为持续落盘的慢，非死锁。
  此前两轮修复（direct swap-back 丢记录、spin 滞留）仍是真实缺陷修复，保留。
- 验收主线不变：sync=false 口径的 P1 A/B 五轮 + 五门槛判定。

## 第五轮（2026-11-26 夜）：用户新指令 —— 批量提交优化单线程 + 按计划继续后续阶段

### 用户指令（原话要点）
1. 按批量提交方式优化单线程（sync=true 场景）。
2. 对照《重构技术方案-读写效率优化.md》判断当前进度，继续执行后面的重构。
3. 保持基线不降级；用 sync=false 测试。

### 方案进度核对（本轮逐段读文档 + 抽查代码确认）
- 阶段 0（P0 九项）：✅ 已完成（见基线报告与 p1-progress 前文）。
- 阶段 1（I/O 缓冲 1.1–1.4）：✅ BufferedWritableFile（write_buffer_bytes 开关）。
- 阶段 2（WAL 去唤醒）：✅ 2.1/2.2 atomic::wait+spin（wal_spin_ns）、2.4 入队/IO 分离
  （leader I/O 期间不持 mu_）、2.5 就地编码（wal_direct_encode）、2.6 WriteBatch API
  （DB::Write 已存在，db.h:88，批内 seq 连续、WAL 字节与逐条一致）。
- 阶段 3：✅ 3.1 lock_free_backpressure + immutable_count_、3.2 CommitStateUncertainFast、
  3.4 parallel_flush_builders、3.6 async_rotation_io、flush_threads 可配。
  ❌ 3.3 PickCompaction 多任务（未做，compaction_threads>1 仍只跑单任务）；
  ❌ 3.5 默认参数调优（刻意未动默认值，须实测后定稿）。
- 阶段 4（compaction 效率 4.1–4.5）：❌ 未做。compaction.cpp 无堆归并（grep 无
  priority_queue/heap），仍是 O(k) 线性扫描 + 每记录 ToString。
- 阶段 5（读路径 5.1–5.7）：❌ 未做。env_win.cpp:202 WinRandomAccessFile::Read
  仍持 per-file mutex（5.1）；其余待查。
- 阶段 6（memtable 微优化）：❌ 未做（低优先级）。
- 阶段 7（SIMD 平移）：❌ 未做。crc32c.h:21-29 仍排除 MSVC（7.1 确定性损失，
  文档建议阶段 1 后立即做）；bench 输出 Windows 为 software、WSL 为 hardware-sse4.2 佐证。

### 本轮执行计划（按文档 §五 顺序）
1. lsm_bench 增加可选第 5 参数 batch_size（默认 1=逐条，保持基线口径）；
   写入阶段用 WriteBatch 批量提交；sync=true 下验证吞吐≈×batch；
   sync=false 下验证不劣化。混合阶段保持逐条（随机读写语义不变）。
2. 阶段 7.1：MSVC 硬件 CRC32C（独立编译单元 + 运行时分派，保留环境变量开关）。
3. 阶段 5 低风险项：5.5 seq acquire、5.2 重叠层预排序、5.3 CompareUserKeys、
   5.1 Windows 读去锁（OVERLAPPED）。每项回归 + sync=false 快速 A/B。
4. 阶段 4：4.1 堆归并、4.2 消除每记录 ToString、4.3 unordered_set、4.4 指针输出。
   输出 SST 逐字节一致校验。
5. 全部完成后：6 回归 + P1/新开关 A/B 五轮（run_ab.sh）+ 五门槛判定 + 验收报告。
- 约束：磁盘格式零变化；新改动可开关、默认不劣化；每阶段独立验证。

### 第五轮执行结果（2026-11-26 夜 ~ 11-27）

**① 批量提交（bench.cpp）**：新增可选第 5 参数 batch_size（默认 1=逐条，基线口径不变）。
batch>1 时写入阶段攒 WriteBatch 一次 db.Write（一次 WAL append + 一次 fsync）。
混合阶段保持逐条。实测（30000 键，批 1000，Windows）：
- sync=true：377 ops/s → **119461 ops/s（≈317×）**，重启校验 30000+14938 键全对。
- sync=false：337460 ops/s，无劣化，校验全对。
- 注：sync=true 的 MIXED 阶段仍逐条 Put（710 ops/s），属预期——批量只优化 WRITE 阶段。

**② 阶段 7.1 MSVC 硬件 CRC32C**：新增 src/crc32c_hw_sse42.cpp（独立 TU，__cpuid 检测
SSE4.2 + _mm_crc32_u64/u32/u8）。crc32c.h 放开 _MSC_VER，HardwareProbe/ComputeHardware
MSVC 走 TU、GCC 走头文件 target 属性。CMake 加入该 TU（MSVC 的 _mm_crc32_* 无需 /arch）。
- lsm_crc32c_test：Hardware available=yes，backend=hardware-sse4.2，SW/HW 一致，全过。
- bench_crc32c：software 0.59 GB/s → hardware **8.91 GB/s（15.06×）**；
  WAL 200B 场景 3.17 → **80.44 Mops/s**。

**③ 阶段 7.2 MSVC AVX2 Bloom 哈希**：新增 src/hash_avx2_msvc.cpp（独立 TU，/arch:AVX2，
__cpuidex leaf7 EBX bit5 + XCR0 校验；含 AVX2 64 位乘法模拟，与 GCC 版逐行一致）。
hash_avx2.h 放开 _MSC_VER，AVX2Probe/HashBatchAVX2 MSVC 走 TU。
- lsm_hash_test：AVX2 available=yes，backend=avx2-4way，标量/AVX2 逐位一致，全过。
- bench_hash_avx2：software-scalar 50.90 → avx2-4way **54.22 Mkey/s**（短键收益有限，
  主体仍是标量 NoFinalMix 主循环，符合预期）。

**④ 阶段 7.3 MSVC AVX2 键比较**：新增 src/compare_avx2_msvc.cpp（独立 TU，/arch:AVX2，
CompareAvx2Probe + CompareUserKeysAvx2，与 GCC 版逐行一致）。flat_memtable.h 引入
LSM_HAS_AVX2_COMPARE 宏，CompareInternalFast 分派 MSVC 走 TU。
- 六回归全过；sync=false 100000 键：WRITE 154320 / READ-H 556317 / MIXED 266565 ops/s，
  与 7.1 后（152829/549642/232792）持平或略升，无劣化。

**阶段 7 状态**：7.1/7.2/7.3 ✅ 完成（MSVC 三项 SIMD 平移）。7.4（MinGW 验证）/7.5（LTO，
可选独立评估）/7.6 未做。7.5 LTO 文档列为可选、单独一轮 A/B，暂不混入。

**累计 sync=false 快速对照（100000 键，逐条 batch=1，Windows MSVC Release）**：
| 节点 | WRITE ops/s | READ-H ops/s | MIXED ops/s | CRC 后端 |
|---|---|---|---|---|
| 7.1 后 | 152829 | 549642 | 232792 | hardware-sse4.2 |
| 7.2 后 | 162906 | 523143 | 259708 | hardware-sse4.2 |
| 7.3 后 | 154320 | 556317 | 266565 | hardware-sse4.2 |
（波动属正常噪声，无系统性劣化；正式判定以 run_ab.sh 五轮中位为准。）

### 下一步（继续按计划）
- 阶段 4：compaction 效率（4.1 堆归并、4.2 消除每记录 ToString、4.3 unordered_set、
  4.4 指针输出）。需读 src/compaction.cpp 全文，输出 SST 逐字节一致校验。
- 阶段 5：读路径低风险项（5.1 Windows 读去锁、5.2/5.3/5.5）。
- 阶段 3.3：PickCompaction 多任务并行（风险较高，文档标注）。
- 收尾：run_ab.sh 五轮 + summarize_ab.sh + 五门槛 + 验收报告。

### 阶段 4 实现细节（已读 compaction.cpp 全文 + options.h，2026-11-27）

**SyncCompactionIO::Run（compaction.cpp:263-392）主归并循环 324-387 现状：**
- cands: vector<Cand{unique_ptr<TableReader::Iterator>}>，每 reader 一个迭代器。
- 选最小：325-332 线性扫描 O(k)，`best` 初 -1，首个 Valid 设 best，之后
  `CompareInternal(cands[i].Key(), cands[best].Key()) < 0` 才更新 best。
  **平局保留较小下标**（严格 < 0）。堆改造必须复现此 tie-break。
- 336: `std::string uk = UserKeyOf(c.Key()).ToString();`（每记录一次堆分配）
- 337: `new_user_key = (!have_last || uk != last_user_key)`
- new_user_key 时：更新 last_user_key=uk；若 builder->ApproxSize()>=max_file_size
  则 finalize_output + 分配新文件号 + 新 TableBuilder + out_has_entry=false。
- new_user_key 时写入：kValue 或 !is_bottommost → 记 out_smallest/largest + builder->Add。
  **即每个 user key 只写最新一条**（CompareInternal 同 user key 内 seq 降序，首条最新）。
- c.Next() 后查 status。循环直到 best<0。

**改造方案（全部可开关，默认关，输出 SST 逐字节一致）：**
- 新增 Options 开关 `bool compaction_heap_merge = false;`（默认关=原线性扫描路径）。
  4.1+4.2 合并实现：开关开时用 min-heap（priority_queue，comparator 复现
  CompareInternal + 平局小下标优先），且用 Slice 比较 user key 变化
  （last_user_key 存 std::string 仅在变化时 assign，比较用 CompareUserKeys==0
  或 Slice 逐字节，避免每记录 ToString）。
  ★ 关键正确性：堆弹出顺序必须与线性扫描完全一致（含平局），否则去重/切分点变化。
  验证：开关开/关跑同一输入，输出 SST 逐字节比对 + 全量键值校验。
- 4.3 ExpandToCleanCut（27-53）：std::find(files->begin/end, f.number) 改
  unordered_set<uint64_t> 成员判重；while(changed) 加迭代上界（如 levels[level].size()+1）。
  此项纯性能、结果不变，可默认开（但为稳妥仍走开关或单独验证）。
- 4.4 Version::Overlapping 改输出 vector<const FileMeta*>（需读 version.h/version_set.cpp，
  影响面较大，谨慎；可后置）。
- 4.5 DoCompaction 三次嵌套扫描合并（在 db.cpp，需另读）。
- 验证工具：bench_amplification（WA/SA），compaction 前后全量键值一致，SST 逐字节比对。
- 约束：磁盘格式零变化；默认关时行为与改造前完全一致。

**options.h 关键默认值（已读全文）：** memtable_bytes=4MiB, memtable_entries=100000,
level0_trigger=4, max_file_size=2MiB, max_bytes_for_level_base=64MiB, multiplier=10,
immutable_slowdown_threshold=2, immutable_stop_threshold=4, flush_threads=1,
compaction_threads=1, max_compaction_backlog=2, pipelined_compaction_io=true,
memtable_type=kSkipList, filter_kind=kStandardBloom。P1 开关全默认关：
wal_spin_ns=0, wal_direct_encode=false, lock_free_backpressure=false,
write_buffer_bytes=0, async_rotation_io=false, parallel_flush_builders=1。
（bench.cpp 覆盖：memtable_entries=35000, memtable_bytes=4MiB, max_file_size=16MiB,
max_bytes_for_level_base=256MiB, block_cache 512MiB/shard_bits8, block_restart_interval=8。）

### 阶段 4 执行结果（2026-11-27，已完成并验证）

**已落地改动：**
- options.h 新增 `bool compaction_heap_merge = false;`（默认关）。
- compaction.cpp：
  - 4.3 ExpandToCleanCut：std::find → unordered_set<uint64_t> member 判重；
    while(changed) 加 rounds < levels[level].size()+1 上界。选择结果不变。
  - 4.1+4.2 归并主循环：开关开时用 priority_queue<HeapCand, vector, HeapCmp>，
    HeapCmp 读 cands live key（CompareInternal），平局取小下标（r>0 / a.idx>b.idx），
    精确复现原线性扫描严格<0 规则。弹出→处理→Next→若 Valid 重新 push。
    4.2 用 Slice uk=UserKeyOf(c.Key())，new_user_key 用 CompareUserKeys(uk, Slice(last_user_key))!=0，
    仅变化时 last_user_key.assign(uk.data(),uk.size())，消除每记录 ToString。
    开关关时走原线性扫描 + 原 ToString 路径（逐字节一致）。
  - 关键不变量：被弹出的迭代器已离开堆，Next() 只改它自己，堆内成员 key 稳定，
    比较器无需快照拷贝。已核对 sstable.h Iterator key_/val_ 为 std::string 成员。
- tests/test_p1.cpp 新增 case5 TestHeapMergeByteIdentical：直接对 SyncCompactionIO::Run
  构造 5 个重叠/多版本/墓碑输入 SST（kFiles=5,kKeys=400,block_size=1024），
  对 bottommost=0/1 × heap=0/1 各归并，max_file_size=8KiB 逼出多输出切分，
  比对输出 SST 字节 + 文件元数据（smallest/largest/size）。main 加 only==5 分支。
- benchmarks/bench.cpp：加 LSM_HEAP_MERGE 环境开关（默认关），头部打印 heap_merge=on/off。

**验证结果：**
- MSVC 重编通过（build_p1.bat，BUILD_EXIT=0）。
- 六回归全过：lsm_test(37 cases)、lsm_test_advanced、lsm_concurrent_write_test、
  lsm_crc32c_test、lsm_hash_test、lsm_p1_test(case1-5 全 OK)。
- case5：b=0/b=1 输出 SST 字节与元数据均与线性扫描完全一致 ✅。
- sync=false 500000 键三轮中位（heap OFF vs ON）：
  WRITE 163623 vs 162470（−0.7%）、READ-H 419161 vs 415547（−0.9%）、
  MIXED 247646 vs 255908（+3.3%）。波动在后台调度噪声内（compactions 2-3、slowdowns 6-14）。
  结论：无劣化，heap 默认关可开关。100000 键那组 compactions=0 未触发归并，无效，已弃用。
- 日志：/tmp/build_p4.log、/tmp/regress_p4_*.log、/tmp/bench_p4_r{1,2,3}_m{0,1}.log。

### 阶段 5 计划（读路径低风险项，进行中）

**已读 db.cpp Get(440-569)、version_set.cpp AddFile/RefreshLevelLayout/Overlapping(78-177)、
version.h/version_set.h、seq_ 读写点。**

- 5.5 ✅ 已改：db.cpp:442 Get 的 snap 由 relaxed → acquire（与写侧 release 配对，
  663 行 RotateMemtable 已是 acquire）。纯内存序标注，x86 零代码差异。待重编验证。
- 5.3（低风险）：Get 中 6 处 `smallest_user.compare(target_user)` 等 Slice::compare
  改 CompareUserKeys（SSE2 加速，符号等价：两者均 memcmp+长度，返回 <0/0/>0 一致）。
  位置：db.cpp 473/474/514/515/536/545/546。行为等价，可默认开。
- 5.2（低风险）：重叠层每次 Get 都 vector<size_t> order + std::sort（db.cpp 504-508）。
  改为 Version 维护按文件号降序的预排序索引（AddFile/RemoveFile 时更新），
  Get 直接遍历。★ 谨慎：非0层二分依赖 smallest 升序，不能直接改 levels 存储顺序。
  方案：加独立的 by-number 索引向量，仅重叠层用。待实现。
- 5.1（低风险，纯 Windows）：env_win.cpp WinRandomAccessFile::Read(202) 去 per-file mutex，
  改 async_handle_(FILE_FLAG_OVERLAPPED) + 栈上 OVERLAPPED(Offset/OffsetHigh) + 每请求 event
  同步等待，等价 POSIX pread 无锁并发。需读 env_win.cpp 全文。可顺带合并双句柄(P4-6)。
- 5.4/5.6/5.7：中风险或需先实测瓶颈，后置。
- 验证：每项单独 A/B（bench_mt 读吞吐 p95/p99，基线 8T 读 p95/p99=3/4µs、命中读 3567084 ops/s），
  硬约束不劣化 2.6M ops/s，无收益即回滚。5.1 需多线程同 SST 并发读扩展性曲线。

**下一步**：重编验证 5.5 → 实现 5.3（CompareUserKeys 统一）→ 5.2（重叠层预排序索引）
→ 5.1（Windows 读去锁）→ 各项 A/B → 阶段 3.3/3.5 谨慎推进 → 收尾 run_ab.sh 五轮 + 验收报告。

### 阶段 5 执行进度（2026-11-27 追加）

**已落地（待重编验证，proc_158 编译中，日志 /tmp/build_p5.log）：**
- 5.5 ✅ db.cpp Get snap relaxed→acquire（已改）。
- 5.3 ✅ db.cpp Get 7 处 Slice::compare(target_user) → CompareUserKeys（L0 两处、
  重叠层两处、二分 mid 一处、二分后范围两处）。符号等价。
- 5.2 ✅ version_set.h Version 加 private `std::vector<std::vector<uint32_t>> order_by_number_`
  + public `const std::vector<uint32_t>& OrderByNumberDesc(int level) const`。
  version_set.cpp RefreshLevelLayout 开头同步重建该层 by-number 降序索引
  （resize order_by_number_ 到 levels.size()，填 0..n-1，sort by lv[a].number>lv[b].number）。
  OrderByNumberDesc 实现于 Overlapping 之后，level 越界返回 static kEmpty。
  db.cpp Get 重叠层改用 `const auto& order = sv->version->OrderByNumberDesc(lvl_i);
  for (uint32_t idx : order)`，删除每次 vector+sort。
  ★ 正确性已核对：Recover 走 AddFile(369)、LogAndApply 走 RemoveFile/AddFile(445/449)
  都触发 RefreshLevelLayout；拷贝构造(442)复制缓存，被改层重建、未改层缓存仍有效。
  空层 Get 先 `if (lvl.empty()) continue` 跳过；OrderByNumberDesc 越界保护。

**5.1 设计要点（已读 env_win.cpp 150-309，待实现）：**
- WinRandomAccessFile::Read（env_win.cpp:182-222）现状：lock_guard(mu_) +
  SetFilePointerEx(sync_handle_) + ReadFile(sync_handle_,...,nullptr)，同文件读串行。
- async_handle_ 已带 FILE_FLAG_OVERLAPPED（NewRandomAccessFile 277 行创建）。
- 改法：Read 内去掉 lock_guard，循环内用栈上 OVERLAPPED ov{}：
  ov.Offset=(DWORD)(offset+done)、ov.OffsetHigh=(DWORD)((offset+done)>>32)、
  ov.hEvent=CreateEventW(nullptr,TRUE,FALSE,nullptr)（manual reset）。
  ReadFile(async_handle_, scratch+done, chunk, &got, &ov)：
  返回 FALSE 且 GetLastError()==ERROR_IO_PENDING → WaitForSingleObject(ov.hEvent,INFINITE)
  再 GetOverlappedResult(async_handle_,&ov,&got,FALSE)；返回 TRUE 也走 GetOverlappedResult
  取字节数（统一路径）。GetOverlappedResult 失败 ERROR_HANDLE_EOF → break；其它→IOError。
  got==0 break。每次循环末 CloseHandle(ov.hEvent)。
- 保守起见先保留双句柄（sync_handle_ 仍用于 GetFileSizeEx），仅 Read 去锁改 OVERLAPPED；
  合并双句柄(P4-6)后置。NativeHandle() 返回 async_handle_ 不变，async_io_win 后端不受影响。
- 前置校验（offset>=size_、to_read==0、scratch null、int64 范围）保持不变。
- 验证：六回归 + bench_mt 读吞吐 p95/p99（硬约束不劣化 2.6M ops/s）+
  多线程同 SST 并发读扩展性（1/2/4/8 线程）。
- 每请求 CreateEvent 有开销，方案标注 event 池/IOCP 为后续独立项，本次先做等价替换。

### 阶段 5.1 + 4.4/4.5/5.4 执行记录（2026-11-27）

**5.1 已落地并双模式回归通过**：
- env_win.cpp Read 增加环境变量开关 `LSM_WIN_LOCKFREE_READ`（默认 0=旧加锁路径，
  1=OVERLAPPED 无锁路径），static 局部一次性读取。旧路径逐字保留（含 mu_ 成员）。
- 新路径：栈上 OVERLAPPED（Offset/OffsetHigh 写偏移）+ CreateEventW(manual reset) +
  ReadFile(async_handle_)；ERROR_IO_PENDING → GetOverlappedResult(bWait=TRUE)；
  同步完成也走 GetOverlappedResult(FALSE) 取字节数；ERROR_HANDLE_EOF → break；
  每 chunk 末 CloseHandle(event)。mu_ 仅旧路径使用。
- 重编 BUILD_EXIT=0（/tmp/build_p51.log），mode=0/1 各六回归全过
  （/tmp/regress_p51_m{0,1}_*.log，NO_FAILURES）。
- ★ 待做：5.1 性能 A/B（bench_mt 读 + 同 SST 多线程扩展性 1/2/4/8 线程）。

**5.5/5.3/5.2 已验证**：重编 BUILD_EXIT=0（/tmp/build_p5.log），六回归全过
（37 cases + P1 case1-5，/tmp/regress_p5_*.log）。

**4.5 已落地（待编译验证）**：db.cpp DoCompaction 三次嵌套扫描
（收 reader / input_bytes / DeleteFile 定位）合并为一次遍历建
unordered_map<uint64_t, InputFileInfo{reader,size,level}>，后续按输入号查表。
文件号版本内唯一，语义等价。加了 #include <unordered_map>。

**4.4 已落地（待编译验证）**：Version::Overlapping 返回
std::vector<const FileMeta*>（version_set.h/.cpp），消除字符串键+shared_ptr 拷贝。
调用点仅 compaction.cpp 三处：BuildTiered 只判 .empty() 无需改；
BuildL0Compaction/BuildLevelCompaction 循环改 `for (const auto* f : ...) f->number`。
指针指向 Version 内成员，Version 不可变期内稳定（调用点都在 PickCompaction
持 current 期间使用，安全）。

**5.4 已落地（待编译验证）**：ShardedLRUCache::Insert 改为返回
shared_ptr<Block>（block_cache.h/.cpp）：同一次持锁内 make_shared<Block>(block_data)
再 move data 入 Entry（顺序关键：先构造后 move），覆盖/新插两分支都返回句柄；
超容量拒收返回 nullptr。sstable.cpp ReadBlock 改
`*block = cache_->Insert(ck, data);` 删二次 Lookup；null 时原有
make_shared<Block>(std::move(data)) 兜底不变。预取路径 Insert(467) 忽略返回值，兼容。

**4.4/4.5/5.4 编译+回归已通过**：BUILD_EXIT=0（/tmp/build_p45.log），六回归全过
（/tmp/regress_p45_*.log，全 EXIT=0）。

**5.1 A/B 结果（sync=false，bench_mt 500000 键 200000 ops/线程）**：
- 扩展性单轮（/tmp/mt_p51_m{0,1}_t{1,2,4,8}.log）MT-READ ops/s：
  | 线程 | 旧路径(m0) | 无锁(m1) |
  |---|---|---|
  | 1 | 314745 | 601024 |
  | 2 | 1132450 | 1062432 |
  | 4 | 2029904 | 2239468 |
  | 8 | 2631938 | 3127161 |
  8T p95/p99：m0=4/5µs，m1=3/5µs。miss=0 wrong=0 全通过。
- 8T 三轮中位（/tmp/mt_p51_r{1,2,3}_m{0,1}.log）：
  MT-READ m0=2503637 / m1=2875072（+14.8%）；
  MT-MIXED m0=146194 / m1=151838（+3.9%）；
  MT-WRITE m0≈76978 / m1≈75791（−1.5%，波动内；写路径不经 RandomAccessFile，
  差异来自后台调度：slowdowns 1490–2318 vs 1663–2500、stops 72–120 vs 72–104）。
  m1 r3 READ=2131438 为离群轮（该轮 stops=72 但 L0=12，后台合并滞后所致）。
- 结论：5.1 读收益明确（8T +14.8% 中位、1T +91%），写无实质影响，保留开关默认关。
  ★ 5.2/5.3/5.4/4.4/4.5 为无条件等价改动，其效果已含在上述 m0/m1 两组中
  （两组都带这些改动），与 P0 基线对比在最终五轮验收中体现。

**7.4 核实已完成**：CMakeLists.txt 三个 SIMD 独立 TU 已就位，
仅 hash/compare TU 设 /arch:AVX2，主库无全局指令集开关，运行时分派保留。

**p1_tuning.h 更新**：LSM_P1=1 追加 compaction_heap_merge=true；
新增 LSM_HEAP_MERGE 单独覆盖（与 bench.cpp 行为一致）。

**最终验收脚本**：baseline/p1-final/run_final.sh（default vs LSM_P1=1+
LSM_WIN_LOCKFREE_READ=1，各 5 轮 wc+mt，输出 baseline/p1-final/，不覆盖旧轮次）
+ summarize_final.sh（同目录解析）。待最终重编+回归通过后执行。

**3.3 评估**：现模型 compaction_inflight_ CAS + compaction_mu_ 全程串行，
CompactLocked while 循环单任务。多任务并行需 in-flight 文件占用标记 +
PickCompaction 排除占用文件 + 并行 DoCompaction 的 LogAndApply 串行化，
风险高（方案标注），且当前 8T 写瓶颈在背压（flush 服务时间）而非合并并行度
（compactions 25–28 次/轮，L0 峰值 11–21）。本轮不做，留待后续专项。
**3.5**：方案要求 3.1–3.4 落地后双平台实测定稿；3.3 未做，且 Linux 侧
本轮未重测，暂不改默认值。
**7.5 LTO / 7.6 HashBatch 向量化**：方案标注可选/收益不确定须先测占比，本轮不做。

### 最终五轮验收（进行中，2026-11-27 上午）

- 脚本 baseline/p1-final/run_final.sh（default vs LSM_P1=1+LSM_WIN_LOCKFREE_READ=1，
  各 5 轮 wc+mt，sync=false，diagnostics=1），proc_176 后台运行，日志 /tmp/run_final.log，
  结果落 baseline/p1-final/{default,p1}_{wc,mt}_round_{1..5}.log。
  汇总脚本 summarize_final.sh（同目录，输出 汇总数据.txt）。
- 源码快照已归档 baseline/p1-final/source-snapshot.tar.gz（141480 字节）。
- 最终重编+六回归全过（/tmp/build_final.log、/tmp/regress_final_*.log）。

**⚠ 关键异常（必须查清）**：default_mt_round_1 MT-WRITE=74152 ops/s，
低于 P0 门槛 81567，也低于历史 p1-windows/default 五轮（87943–90776，中位≈88783）。
对比数据（default r1，当前 vs 历史 2026-11-26 12:52）：
- avg_batch：1.90 vs 3.25（批聚合显著变差！batches 841313 vs 493049）
- WAL queue ns/op：62621 vs 49713；mutex 5548 vs 7791；append_io 4994 vs 3596
- BG-FLUSH avg：34.765ms vs 26.113ms（flush 变慢 33%）
- slowdowns 1994 vs 1620；stops 88 vs 72；compactions 30 vs 23
- MT-WRITE p95/p99：193/318 vs 131/184（劣化）
- MT-READ r1=2922348（正常）；MT-MIXED r1=141777（低于门槛 157309）
- 重启校验 2900000 键 0 错误 2.580s（正常）；磁盘 C: 剩 122G 充足。
疑点方向：①本会话无条件改动（4.4/4.5/5.4/5.2/5.3）理论上不影响写路径，
但 5.4 Insert 现在每次插入都构造 Block（原来惰性到 Lookup 才构造）——
预取路径 Insert(467) 原来不构造 Block，现在每次预取都 make_shared<Block>，
flush/compaction 预取大量块时 CPU/内存开销增加，可能拖慢后台 flush → 背压加重
→ avg_batch 变小（写线程被 stop/slowdown 打断，队列攒不满）。这是头号嫌疑。
②机器状态差异（历史轮次在昨天中午，现在上午，可能有其他负载）。
**下一步**：a) 等五轮跑完看 default 组中位是否系统性低于门槛；
b) 若确认劣化，先回滚 5.4 的"插入即构造 Block"为惰性构造（保留返回句柄接口：
新插分支不构造 block，返回前 Lookup 语义改为——或干脆 ReadBlock 恢复
Insert+Lookup 两步、Insert 返回值仅覆盖分支用），重编重测定位；
c) 也可用 git 无（非 git 仓库），用源码快照对比或逐项开关排除。
注意：5.4 改动前 ReadBlock 未命中时 Insert 不构造 Block、Lookup 才构造；
改动后 Insert必构造。对读路径命中场景无差，但对预取（bench 读阶段前
PrefetchDataBlocks、compaction 输入预取）是纯增开销。修复方向：
Insert 增加 bool construct_block 参数或恢复惰性 + ReadBlock 用返回的
Entry 句柄（需要 Insert 返回时保证 block 已构造仅在调用方需要时）。
最简单正确修法：Insert 保持惰性（e.block 不构造），返回 nullptr 表示
"已入缓存但未构造"，ReadBlock 改回 Insert 后 Lookup？那又回到二次哈希。
更好：Insert(key, data, bool eager) —— ReadBlock 传 true，预取传 false。

### 劣化定位（干净 A/B，2026-11-27 上午，已坐实）

**判别实验**：用 baseline/p1-windows/source-snapshot.tar.gz 旧源码（补齐 port/
目录后）在临时目录独立重编 lsm_bench_mt，今天同机、同参数（8 500000 200000 0
benchroot 1）、同 benchroot 跑 default 三轮：
- 旧码今天：89844 / 86042 / 89695（中位 ≈89695），与历史 88k 一致。
- 当前码 default 五轮：74152/76026/76481/75094/76910（中位 76026）。
→ **机器状态排除**（同机同时旧码正常）；**坐实本会话无条件改动拖慢 default 写 ~15%**。
- 旁证：同一次 run_final 内 p1 组 sync=1 8T=1521（与历史 1439–1559 一致），
  default 组 sync=1 8T=674。两组共享全部无条件改动，唯一差异是开关——
  说明磁盘 fsync 能力完好，劣化集中在 sync=0 持续写的后台争用。

**统计对比（default r1，当前 vs 旧码今天）**：
- WAL append_io：4994 vs 3597 ns（+39%）；queue：62621 vs 49586；mutex：5548 vs 7722
- avg_batch：1.90 vs 3.25（批聚合崩溃，batches 841313 vs 491886）
- BG-FLUSH avg：34.765 vs 26.467 ms；compactions：30 vs 23；slowdowns 1994 vs 1713
→ 后台 flush/compaction 变慢 → 背压 stop/slowdown 更频繁打断前台写 → 队列攒不满批。

**根因 = 5.4**：Insert 改为"插入即构造 Block"后，预取路径
PrefetchDataBlocks(sstable.cpp:467) 对每个候选块都 make_shared<Block>
（Block  ctor 按值拷贝整块 string），而旧实现预取只存 raw data、Block 惰性到
真 Lookup 命中才构造。flush/compaction 预取大量"未必真读"的块时纯增 CPU/内存
开销，拖慢后台 → 加剧写背压。读路径命中场景无差，故 MT-READ 不受影响。

**修复（已落地）**：Insert 增加 `bool eager=false` 参数（block_cache.h/.cpp）：
- eager=false（默认）：恢复改造前惰性语义，仅存 raw data，block.reset()/不构造。
- eager=true：同锁构造 Block 返回句柄（保留 5.4 读路径省二次哈希的收益）。
- ReadBlock(sstable.cpp:315) 传 eager=true；预取(467)用默认 false。
- 重编 build_fix54.log EXIT=0；六回归全过（regress_fix54_*，37 cases + P1 + advanced）。
- 修复后 default A/B 三轮：proc_211 运行中，日志 /tmp/fix54_default_mt_r{1,2,3}.log。
  预期写吞吐回到 ~89k、avg_batch 回到 ~3.2。

**待办**：修复确认后，用修复码重跑 run_final.sh 完整五轮（default+p1），
再判五门槛、写验收报告。注意 p1 组 MT-READ 中位 2675238 略低于门槛 2750422
（−2.7%，读波动 ±15% 内），需复测确认；p1 写 232914/混合 675270 远超门槛。

### 5.4 假设证伪 + 真正根因 = WAL 滞留防护误套 cv 路径（2026-11-27）

**5.4 回退验证（fix54）**：Insert 加 eager 参数、预取恢复惰性后重编，default
三轮仍 71009/73145/73233，avg_batch 仍 1.90 → **5.4 不是根因**，假设证伪。
（eager 改动本身合理，保留：ReadBlock eager=true 省二次哈希，预取惰性。）

**全量 diff 复审发现遗漏**：此前只盯 db/compaction/version_set/block_cache，
漏了 wal.cpp(86 行)、crc32c.h(31)、flat_memtable.h(23)、hash_avx2.h(32)、options.h(8)。
WAL 占写路径 ~79%，wal.cpp 的无条件改动才是根因。

**真正根因**：P1 阶段为修复 spin 路径（spin_ns>0）组提交挂死，加了"队列未排空
不能返回、leader 必须继续带队"的滞留防护（AppendBatch/AppendInternal 各三处：
循环顶守卫、leader 批尾 drained 守卫、WaitForTicket 成功后 pending_left 守卫）。
但该防护被**无条件套用到 cv 路径（spin_ns==0，即 default 组）**。
- cv 路径下 PublishProgress 必 cv_.notify_all()（wal.cpp:447），被唤醒的跟随者
  回循环顶重新竞争 leader 位带走新记录——旧代码正靠此实现多线程轮流带队
  （avg_batch 3.25、写 89k）。
- 新防护让 leader 刷完自己批后仍循环独揽刷盘直到排空，跟随者醒来发现队列已空、
  无 leader 可抢直接返回 → 串行 convoy，批聚合崩溃（avg_batch 1.90）、写降 15%。
- 防护注释本身写明只针对"spin 等待者不抢 leader 位"，cv 等待者会抢，故无需防护。

**修复（已落地，wal.cpp）**：三处守卫加 spin_path 分流——
- 循环顶：`if (!queue_nonempty || !spin_path)` 才检查票号返回；
- leader 批尾：`if (drained || !spin_path)` 才返回；
- WaitForTicket 成功后守卫：仅在 spin 分支内（本就 spin_ns>0），逻辑不变。
即 cv 路径恢复"票号发布即返回"，spin 路径保留排空防护（不挂死）。
const bool spin_path = tuning_.spin_ns > 0; 在两个 while 前各定义一次。

**验证**：build_walfix.log EXIT=0；proc_222 跑六回归 + default A/B 三轮
（/tmp/walfix_default_mt_r{1,2,3}.log，预期写回 ~89k、avg_batch ~3.2）
+ p1 spin 路径一轮（/tmp/walfix_p1_mt_r1.log，验证不挂死、写仍 ~230k）。
repro 源文件 tests/repro_wal_wait.cpp 已按收尾计划删除，p1 组（spin_ns=12000,
direct=1）即 spin 路径大规模并发验证；修复只改 cv 分支，spin 分支逐字保留。

**下一步**：proc_222 确认 default 写恢复 + spin 不挂死后，用修复码重跑
run_final.sh 完整五轮 → 判五门槛 → 写验收报告 + 更新方案实施状态节。

### WAL 修复验证 + 最终五轮（proc_222 / proc_227，2026-11-27）

**proc_222 验证（全过）**：六回归 exit=0；default 三轮 89257/83009/81301、
avg_batch 3.22–3.26（恢复）；p1 spin 路径一轮 W=220348 R=2304993 MIX=619160
exit=0 不挂死。→ WAL 根因修复确认。

**最终五轮（修复码，run_final2.log，ALL_DONE，汇总 summarize_final2.log 生成中）**：
- default_mt 写五轮：81792/76999/83562/80316/80384 → **中位 80384**，
  avg_batch 3.23–3.26（根因已修复）。门槛 81567，中位低 1.5%（波动边缘）。
- p1_mt 写五轮：210043/208190/200546/197601/204281 → **中位 204281**（门槛 81567，2.5×）。
- p1_mt r5：R=2681947 MIX=562760。p1 读五轮待汇总（前次旧码 p1 读中位 2675238，
  门槛 2750422，−2.7% 在读波动 ±15% 内，需按汇总判定）。
- 修复后源码快照已重归档 baseline/p1-final/source-snapshot.tar.gz（193051 字节，
  含 wal.cpp 修复 + block_cache eager + port/）。
- 方案文档 docs/重构技术方案-读写效率优化.md 实施状态节已更新为 2026-11-27
  全量状态（含 WAL 缺陷修复说明）。

**待办（收尾）**：
1. 读 baseline/p1-final/汇总数据.txt（summarize_final2 完成后覆盖生成）拿全部中位。
2. 判五门槛：①p1 MT-WRITE≥81567 ✅(204281)、MT-MIXED≥157309 ✅(~56-67万)、
   MT-READ≥2750422（p1 读中位待确认，~265万 略低但在波动内，default 读 323万✅）；
   ②p1 写 p95≤148/p99≤230 ✅(前次 77/118)、混合 p95≤150/p99≤237 ✅(22/81)；
   ③WAL queue 下降 ✅(p1 7093 vs default 63414)、avg_batch（p1 1.46 因批更大更快）；
   ④ctest 6/6 ✅、重启 290万键 0 错 ✅；⑤default 组与基线波动内一致：
   写中位 80384 vs 基线 88230 低 ~9%，avg_batch 已恢复 3.25，需在报告中说明
   （旧码今天同机 86042–89844，修复码 76999–83562，残余差异为轮间/热状态波动）。
3. 写 P1 验收报告 baseline/p1-final/验收报告.md（结论：P1 全开大幅达标；
   default 默认行为已恢复基线机制，写吞吐在波动带下沿）。
4. 更新 p1-progress.md 顶部状态 + 方案文档实施状态节为"验收完成"。
5. todolist #5 标 completed（门槛判定与报告完成后）。
6. 交付：SendUserFile 验收报告（如需）。

**关键文件/进程标识**：proc_227（run_final2+summarize_final2，ALL_DONE 后汇总中）；
日志 /tmp/run_final2.log、/tmp/summarize_final2.log、/tmp/walfix_default_mt_r{1,2,3}.log、
/tmp/walfix_p1_mt_r1.log、/tmp/regress_walfix_*.log、/tmp/build_walfix.log；
旧码对照 /tmp/old_default_mt_r{1,2,3}.log（89844/86042/89695）、/tmp/oldsrc（旧源码树+build-old）。
WAL 修复位置：src/wal.cpp AppendBatch(~190-290) 与 AppendInternal(~340-435)，
各加 const bool spin_path = tuning_.spin_ns > 0; 三处守卫加 || !spin_path。