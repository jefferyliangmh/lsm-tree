# C 阶段实施笔记（正确性修复 + Windows 写性能重构）

用户指令（2026-11-30）：可以改变 MANIFEST 格式；先完成正确性修改，**正确性完成后 git commit 新版本**（已授权）；再按「确定成立」的建议推进；Linux 测试暂停；重点 Windows；写性能尽量接近 RocksDB。

## 任务清单（TodoList #46-#54）
- #46 C0.1 快照连续完成水位 ✅（completed_seq_+watermark_mu_+completed_ranges_；GetSnapshot 改源；失败批经 CompleteSequenceRange；test_snapshot case9/10；13/13 绿）
- #47 C0.2 tiered 底层重写守卫 + CompactLocked 后台单轮化 ✅（BuildTiered 加 opt 参数+字节估算守卫；三策略调用点跳过空输入；CompactLocked(bool drain=true)，后台单轮+pending 续投；TestTieredBottommostGuard；13/13 绿）
- C0 验收：soak 60s PASS writes=3,345,664 reads=20,231,168 write_ops/s=55,617 read_ops/s=336,313 errors=0（baseline/p2-batch1/soak_c0_win_60.txt；不低于 B.4 基线 51,695/319,048）
- 注意：hybrid 底层 tiered 仅当 hybrid_leveled_from > last 才走（测试构造教训）；ctest 必须在 build-msvc 目录跑
- #48 C0.3 Windows 基线重测 ✅（c916efb 五轮中位：WRITE 102587 / READ-H 239807 / READ-M 2090612 / MIXED 120994 / MT-WRITE 87638 / MT-READ 376402；baseline/p2-batch1/C0.3基线中位.md）
- #49 C1 WAL 锁外编码/CRC + leader 自适应聚批 ✅（随 perf/sync-wal 分支归并：就地编码 direct_encode 已有；MaybeGather 改 1µs 片轮询、队列停增 ≈2µs 即带队，上限 group_commit_us 默认 200µs——是否收紧到 10µs 留待实测）
- #50 C2 backlog 谓词 + 三计时 ✅（8f5d413：backlog 谓词 wait_for；flush_mutex_wait_ns/immutable_publish_ns/compaction_lock_hold_ns；TimedFlushLock/TimedCompactionLock 守卫）
- #51 C3 MANIFEST tag6 + L0 最老N + IntraL0 + trivial move ✅（188f94b：tag6=u32下标+u64末序号自描述；最老N双重保守守卫默认关；trivial move 单文件无重叠直移元数据；IntraL0 随分支已有）
- #52 C4 预取独立缓冲 + compaction 失败退避 ✅（b028c9d：EnablePrivatePrefetch 私有缓冲不灌共享 cache；compaction_retry_not_before_ms_ 冷却窗口）
- #53 C5 Bloom 浅层位 + hybrid 短窗口 + WAL 大小上限 ✅（21dca91：Bloom 浅层位现状已合理保持；hybrid_ratio_window 短窗口默认关；max_wal_bytes 默认 64MiB 四处同口径）
- #54 终验 ✅（21dca91：五轮中位 WRITE 116484/+13.5%、READ-H 328194/+36.9%、MT-WRITE 97574/+11.3%、MT-READ 394799/+4.9%、MIXED 165451/+36.7%；读无退步硬门槛通过；soak_c5 PASS errors=0 write 54573；全量回归 16/16 绿；详见 baseline/p2-batch1/C阶段终验对比.md）

## perf/sync-wal 分支归并（2026-12-05，用户授权）
- 远程分支 7 提交（c6464c1..80ccf0a）基于 master 40bf2d0，快进归并；分析详见 docs/sync-wal分支分析与修正.md
- fsync=true 评估：预算刷盘+封口换段+段池预建+预分配方向正确（同构 RocksDB），属先进有效
- 修正 4 处：①显式按批 sync 不被预算降级（FlushBatch batch_sync 无条件 Sync + DB 只传 wo.sync）②自适应聚批停增即止 ③预建段 NewAppendableFile 防截断崩溃残留 ④bytes_per_sync 提交后即时评估
- 修正提交 c916efb；测试自身修正：SuperVersion 延迟释放等读线程首读、l0_slowdown 改语义判定（去机器速度依赖）
- 构建：build-msvc（MSVC Release+Ninja）；build-msvc-setup.bat 为 vcvars64+cmake 构建脚本（未跟踪）

## C0.1 设计定稿（快照完成水位）
**缺陷**：seq_ 是并发批乱序完成取最大者（db.cpp:676-680/702-703）；GetSnapshot 取 seq_（db.cpp:935-937）→ 快照 seq 覆盖尚未插完的较小号段 → 同一快照先读 NotFound 后可见（快照内容随时间变化，违反不可变性）。
**方案**：连续完成水位。新成员（db.h，seq_ 声明 L335 附近之后）：
- `std::atomic<uint64_t> completed_seq_{0}`（release 发布/acquire 读）
- `std::mutex watermark_mu_`
- `uint64_t next_expected_ = 1`（watermark_mu_ 保护）
- `std::map<uint64_t,uint64_t> completed_ranges_`（first→last，watermark_mu_ 保护；需 #include <map>）
新私有方法 `void CompleteSequenceRange(uint64_t first, uint64_t last)`：
1. lock watermark_mu_
2. seq_ max 推进（relaxed load + release store，替代原两处 if(last>seq_)...）
3. completed_ranges_[first]=last（emplace）
4. while 首区间 first <= next_expected_：next_expected_ = max(next_expected_, 首.last+1)；erase 首
5. completed_seq_.store(next_expected_-1, release)
**改造点**：
- db.cpp:675-680（SkipList 快路径）与 701-703（慢路径）：`if(last>seq_)...store` 两行 → `CompleteSequenceRange(s, last)`（last 变量已有）
- db.cpp:736-740 AdvanceFailedSequence：持 memtable_mu_ 改持 watermark_mu_，内部改调 CompleteSequenceRange(sequence 为段尾时 first 未知——失败调用点 db.cpp:653 传的是 s+entries.size()-1；**改调用点为 CompleteSequenceRange(s, s+entries.size()-1)**，AdvanceFailedSequence 函数可删除或改签名；db.h:326 声明同步）
- db.cpp:395（seq_.store(recovered_sequence) 后）：`next_expected_ = recovered_sequence+1; completed_seq_.store(recovered_sequence, relaxed);`（构造期单线程；只读路径也经过 395）
- db.cpp:935-937 GetSnapshot：`seq_.load(acquire)` → `completed_seq_.load(acquire)`，注释更新（水位=已连续完成的最大序号，快照不覆盖在途号段）
- 普通 Get（db.cpp:762）仍用 seq_（读性能与既有语义不变）；RotateMemtable（1073）/flush edit（1301）/DoCompaction edit（1847）仍用 seq_（MANIFEST LastSequence 语义不变，恢复用）
- db.h:172 GetSnapshot 注释、db.h:245-249 WriteInternal 注释、db.h:324-326 同步
**性能注意**：每批一次短锁+map 操作；先做正确简单版，C1 后实测若显著再优化（无锁 CAS 快路径）。
**测试**（tests/test_snapshot.cpp，main 在 L425-441，cases[] 追加 {9,Case9}）：
- case9 快照不可变性压力：4 写线程各 Put 500 键（键空间不相交，Key(i)/Val(i) 脚手架已有），主线程循环 ~10 轮｛取快照→全部 2000 键读两遍→断言两遍 status+value 逐键一致→释放｝；writers join 后终快照断言 2000 键全可见。旧实现高概率失败，新实现必过。需 <atomic> <thread>（文件现有 include 无 thread/atomic，要补）。
- 既有 case1-8 天然回归水位推进（单线程顺序写水位必须跟上，否则全挂）。
- 头注释 L14-28 守护点清单补 case9；argv 范围注释 1..8→1..9。

## C0.2 设计定稿（tiered 守卫 + 后台单轮）
**缺陷1**：BuildTiered（src/compaction.cpp:161-197）最底层 to_level==from_level 无文件数下降守卫；TieredPolicy::PickCompaction（325-336）首达标层即 push+return；HybridPolicy 三处调用（359/372/388）。CompactLocked while(true)（db.cpp:1690-1722）→ 底层大数据量时无限原地重写+前台永久 backlog 减速。
**方案**：
- BuildTiered 签名加 `const Options& opt`（调用点都有 opt）。to_level==from_level 时：total=Σfile_size；est=ceil(total/opt.max_file_size)（**max_file_size 字段名需在 options.h 核实**，compaction 输出切分用它）；est >= 输入文件数 → 返回空 Input（保守：字节上界估算，无去重收益假设）。
- 三个 PickCompaction 调用点：BuildTiered 返回空 input_file_numbers 时**不 push、继续扫下一层**（不能 return 空任务）。
- **CompactLocked 加 bool drain 参数**：前台 Compact()（db.cpp:1672-1681）传 true 保持扫到空语义（既有测试依赖）；后台 CompactionWorkerBody（1656-1668）传 false 单轮即返回，单轮后再 Pick 一次判还有活 → compaction_pending_.store(true) → 工单尾部续投（1645-1647 已有）。db.h 声明同步。
**测试**（tests/test_advanced.cpp，TestPolicies 在 L215-265 可参照；main L762 无参）：
- 新增 TestTieredBottommostGuard：纯策略单元。v.levels.resize(4)，最底层 level3 放 fanout=3 个文件：每 file_size=max_file_size → est=3>=3 → Pick 空；file_size=max_file_size/4 → est=1<3 → 有任务且 to_level==3。非底层（level1→2）不受守卫影响。hybrid 写密集底层同样被拦。Version::AddFile(level, VersionEdit::FileMeta, nullptr) 构造法见 TestPolicies L227-236。
- DB 级：既有 TestTieredNoResurrection（L270-309）回归前台 Compact 语义。

## 关键代码位置（已核实）
- WriteInternal 主体 db.cpp:588-730；WAL 失败推进调用点 653；AdvanceFailedSequence 736-740
- GetSnapshot 935-937；Get 758-763；GetAtSequence 777+；WaitForWriteCapacity 959-1035（backlog 无谓词 1028-1029）
- RotateMemtable last_sequence=seq_ 1073；flush edit.SetLastSequence(pending.last_sequence) 1301；DoCompaction edit 1847
- ScheduleCompactionWork 1629-1650（CAS 去重+尾部续投）；CompactionWorkerBody 1656-1668（失败只打日志 1665-1667）；Compact 1672-1681；CompactLocked 1690-1722；BackgroundLoop 2045-2076（bg_interval_ms 巡检补投）
- flush 失败退避先例 1598-1609（flush_retry_not_before_ms_ = now+bg_interval_ms）
- BuildTiered compaction.cpp:161-197；TieredTrigger 204-210；BuildL0Compaction 221-249（全量取 L0 理由注释 214-218）；LeveledPolicy::PickCompaction 298-320；TieredPolicy::PickCompaction 325-336；HybridPolicy 346-391；MakeCompactionPolicy 395-405
- FileMeta（version_set.h:45-51）：number/smallest_ikey/largest_ikey/file_size/reader，**无 last_sequence**（C3 tag6 加）
- VersionEdit::FileMeta（version_edit.h:44-50）；AddFile 签名 53-57
- WAL：AppendBatch 编码/CRC 锁内 wal.cpp:181-229；leader swap 265-274；解锁 I/O 280-282/574-588；sync 602-611；WaitForTicket 522-571；wal_spin_ns 默认 0（options.h:226-233）
- 预取灌共享 cache sstable.cpp:660-664；惰性插入 571-573；32 块窗口 607
- BitsForLevel filter_policy.h:72-79（L0 减 2 深层加 min(level,3)，钳 [4,16]）；Tune 87-100；默认 kStandardBloom options.h:197
- hybrid 累计读写比 db.cpp:1692-1702（栈上 pick_opt 副本，TSan 修复不回写 opt_）
- L0 按文件号降序 version_set.cpp:176-181；version_edit tag 1-5（无 6）
- 孤儿清理 version_set.cpp:646-665；MANIFEST 每 edit Sync 883-907；号预留 256（options.h:220-222）
- compaction_inflight_ 全库单 compaction（db.cpp:1631-1634）；compaction_threads 默认 1 无额外收益（options.h:171-173）
- WritePathStats db.h:54-69（有 wal_mutex_wait_ns/wal_queue_wait_ns/wal_batches/wal_records；缺三计时）
- Stats db.h:73+；GetStats db.cpp:2108+
- test_snapshot.cpp：Check/Step/Root/Key/Val/OptFor(memtable 64MiB,level0_trigger=1)/ExpectValue/ExpectNotFound 脚手架 L46-115；main 425-441
- test_advanced.cpp：TestPolicies 215-265；TestTieredNoResurrection 270-309；BaseOptions(name) 脚手架；main 762
- test_checkpoint.cpp 8 用例全绿（B.4 已交付）；test_support.h FaultInjectingFileSystem L124+（LinkFile 透传，CopyFile 不透传）

## 验收与约束
- 构建：cmd //d //s //c "build-msvc\build_p1.bat"（cwd=项目根 C:\Users\Home\Desktop\lsm-tree；构建前 tasklist 查残留 lsm_ 进程）
- 回归：ctest -C Release（cwd=build-msvc）13 项；单跑 MSYS2_ARG_CONV_EXCL='*' ./build-msvc/Release/lsm_xxx_test.exe [N]
- soak 口径：--seconds 60 --keys 100000 --threads 4 --read-pct 20 --vmin 64 --vmax 1024 --report baseline/p2-batch1/soak_cX_win_60.txt；B.4 基线 writes=3,108,864 reads=19,187,200 errors=0
- 性能判定=同机交错五轮中位；读不退步硬门槛；不达标就撤
- 中文注释同步；UTF-8 无 BOM；Edit 前必须 Read 同路径覆盖匹配区；业务代码禁 #ifdef _WIN32；最小改动
- **C0.1+C0.2 完成并全绿后 git commit（用户已授权）**；此后各轮是否 commit 听用户
- Linux 测试暂停；云端 1h 结果用户自行处理
- 旧评估数字（写 40,208/读 2,614,064/RocksDB 394,288/LevelDB 168,099）基于 30973c77 已作废，C0.3 重测
- git 现状：基线 411ce1c，工作区大量未提交改动（B 阶段全部在内）——**首次 commit 会把 B 阶段+C0 一起提交**，commit message 要涵盖