# compaction 停摆缺陷修复记录（2026-11-30）

用户授权原话：「无论是在重构的那个阶段，后面如果发现是引擎的重要缺陷，请及时修正。」

## 一、实证数据

### soak1h（/root/benchroot/soak1h，报告止于 3604s 采样行，无尾段）
- 负载段：3604.3s，writes=176,692,992 / reads=897,559,808，
  write≈49,023 ops/s、read≈249,025 ops/s，errors=0。
- sst_live：51(5s)→801(60s)→8,000(492s)→15,845(1003s)→24,029(1765s)→36,969(3599s)，
  净增≈10.3 个/s，全程线性不回落。
- flushes=42,774（≈11.9/s）；compactions 前 ~1000s 涨到 24 后全程停增。
- sst_deleted / wal_deleted 全程 0；wal_live=1、other=7 恒定。
- RSS 146.8→1201.9 MiB 线性爬升（与存活 SST 元数据同步，堆积伴生）。
- imm/peak 恒 0/4，fq/cq≤4/1，无背压积压迹象。
- 云端状态：tmux soak 会话 [exited]；df /root 240G 用 63G 余 178G；
  du soak1h = 55G。

### soak600k（--keep 受控复现，/root/benchroot/soak600k，报告 240 行止于 603s）
- compactions 同样早停于 24（578s 时 flushes=13,590 / compactions=24 / sst_live=8,395）。
- 用户实测：程序打印 `[soak] load done: ...` 后持续不退出，CPU 占比 45%，已强制终止。
  → 卡死点在收尾 Flush/Compact 收敛（soak 工具 L497-498 db->Flush() / db->Compact()）。

## 二、根因（两处 O(k²)/O(n²) 叠加，正反馈失控）

1. **默认线性 k 路归并 O(k²)**：`include/lsm/options.h` L188
   `bool compaction_heap_merge = false;`（注释 L181-187）。
   `src/compaction.cpp` L516 `const bool use_heap = opt.compaction_heap_merge;`，
   L536-547 线性路径每条记录 O(k) 扫全部候选。
   L0 堆积后单轮输入 k 达数千~数万 → 每条记录数千次比较 → 单轮归并数小时不完 →
   compactions 计数停增、收尾 Compact 卡死（45% CPU = 单核线性扫描）。
2. **clean-cut 全量扩张放大 k**：`BuildL0Compaction`（compaction.cpp L215-243）
   取全部 L0 + L1 重叠 + ExpandToCleanCut；10 万键均匀分布 → 每个 flush 文件
   横跨全键域 → 每轮 L0→L1 实际重写整个 L1，L1→L2 级联同理。
   轮次耗时随数据量线性涨，与线性归并叠加成正反馈：越堆越慢、越慢越堆。
3. **版本提交逐文件 O(n² log n)**：`src/version_set.cpp`
   - LogAndApplyLocked L676-685：对每个 DeletedFile 调 RemoveFile、每个 AddedFile
     调 AddFile；而 AddFile（L148-171）/RemoveFile（L178-187）每次都对整层
     sort + RefreshLevelLayout（L206-269，含 order_by_number_ 重建再排序）。
     大轮次提交 k 个删除 × O(n log n) → 提交本身也卡死。
   - Recover L562-572 同样逐文件 AddFile → 3.7 万文件重开库启动 O(n²)。
4. 背压无文件数维度（WaitForWriteCapacity db.cpp L926-1002 只看 immutable
   队列与 backlog=在途+排队；单 compaction 线程下 backlog 恒 1 < 2）→ 堆积无阻尼。
   （此项属行为变更，本轮不动，留作后续独立轮。）

## 三、修复方案（磁盘格式零变化、语义零变化、最小改动）

A. **堆归并默认开启**：options.h L188 改 `true`，同步改注释（L181-187、
   compaction.cpp 头注 L12-15、L514-515 行内注）。
   正确性依据：tests/test_p1.cpp L350-406 已有 false/true 输出逐字节一致守护。
   复杂度 O(k)/记录 → O(log k)/记录。LSM_HEAP_MERGE 环境开关仍可显式关（A/B 回退）。
   涉及注释同步：benchmarks/bench.cpp L15、L168-171（改前须 Read）。
B. **版本批量提交**：include/lsm/version_set.h Version 类新增
   `AddFileDeferred` / `RemoveFileDeferred`（只改容器，不排序不刷新）与
   `SortAndRefreshLayout(int level)`（排序 + RefreshLevelLayout 一次）。
   既有 AddFile/RemoveFile 语义保留（tests 直接调用它们）。
   version_set.cpp：
   - LogAndApplyLocked 改用 deferred 循环 + 收集 touched levels + 每层一次
     SortAndRefreshLayout；
   - Recover 装入循环同改（deferred + 末尾逐层刷新）。
   最终排序布局/disjoint 标志/order 索引与逐文件路径完全一致 → MANIFEST、
   读路径、恢复语义零变化；提交复杂度 O(k·n log n) → O(n log n)。
C. 新增守护测试（tests/test_advanced.cpp 追加）：批量 deferred+refresh 与
   逐文件 AddFile/RemoveFile 产生完全一致的 levels 顺序、level_disjoint、
   OrderByNumberDesc。
D. 不改：背压文件数维度、L0 输入分批、clean-cut 策略、任何磁盘格式常量。

## 四、验证与交付

1. Windows 本地：先查残留 lsm_ 进程 → cmd //d //s //c "build-msvc\build_p1.bat"
   → ctest -C Release（cwd build-msvc，11 项）→ test_p1 字节一致守护必过。
2. 本地 lsm_soak 60s×3（默认参数）：预期 compactions 持续增长、sst_live 有界、
   handles 趋势 OK → RESULT: PASS。
3. 用户云端（VS2026 rsync 同步后远程重新生成，产物 out/build/release）：
   先 600s --keep 复测确认 compactions 不停增，再 1h 档；
   命令沿用 ./out/build/release/lsm_soak；跑前 ulimit -n 65536。
   旧数据目录 /root/benchroot/soak1h（55G）与 soak600k 由用户自行决定清理。
4. 文档更新：基线报告.md（art-f63fa1f1bd63）与本记录、流程文档（art-00574fe4add1）
   补修复说明；SendUserFile relation=update。
5. TodoList #43 跟踪；不擅自 git commit。

## 五、关键路径速查

- 项目根 C:\Users\Home\Desktop\lsm-tree；远程 /root/.vs/lsm-tree/，
  构建产物 out/build/release/；主机 iZc515xxgw7daaZ。
- 归档：baseline/p2-linux/soak1h.txt、soak600k.txt（待 cp）、soak60_r1..3、soak60d_r1..3。
- 用户附件源：C:\Users\Home\Desktop\Test\soak1h.txt、soak600k.txt。
- 修改目标行号：options.h L181-188；compaction.cpp L12-15/L514-516；
  version_set.h L75-100；version_set.cpp L148-187/L562-572/L676-685；
  bench.cpp L15/L168-171（须先 Read）。
- 既有测试约束：test_p1.cpp L350-406 堆/线性字节一致；test_advanced.cpp
  L233-236/L492-509 直接调 AddFile/RemoveFile（保留原语义即不破坏）。

## 六、实施结果（2026-11-30 当日完成）

实际改动文件（方案 B 定稿为「L0 输入分批不做」——正确性风险高，堆归并
默认开后单轮 O(log k) 已消除停摆主因；背压文件数维度留独立轮）：
1. include/lsm/options.h：compaction_heap_merge 默认 false→true，注释同步。
2. src/compaction.cpp：头注与 use_heap 行内注同步（代码逻辑零改动）。
3. include/lsm/compaction.h：两处默认值注释同步。
4. benchmarks/bench.cpp：两处注释同步（LSM_HEAP_MERGE 语义不变）。
5. include/lsm/version_set.h：Version 新增 AddFileDeferred /
   RemoveFileDeferred / SortAndRefreshLayout 声明。
6. src/version_set.cpp：AddFile/RemoveFile 重构为 deferred+刷新组合
   （对外语义不变）；LogAndApplyLocked 与 Recover 改批量登记+批末逐层刷新。
7. tests/test_advanced.cpp：新增 TestBatchRegistrationEquivalence
   （乱序登记/删除/自动扩容后与逐文件路径逐项比对顺序/disjoint/降序索引）。

验证：
- Windows 全量重编译通过；ctest -C Release **11/11 全绿**（含 test_p1
  堆/线性字节一致守护）。首跑 advanced 失败系新测试自身断言写错
  （删横跨文件后 L0 剩两段本就不相交），修正断言后全绿；引擎代码未因此改动。
- Windows soak 60s（soak_fix_win_60.txt）：compactions 6→67 持续增长，
  flushes 564，收尾 Flush/Compact+双校验 bad=0，RSS/句柄趋势 OK，
  **RESULT: PASS**（对照修复前同档 compactions 仅 ~23 且句柄 LEAKING）。
- Windows soak 600s（soak_fix_win_600.txt）：与原停摆复现同时长，RESULT: PASS。
  compactions 6→645 持续增长（修复前冻结 24）；flushes 5,935；句柄 106~414
  锯齿有界、post-load 149；收尾 Flush/Compact 自然完成、双校验 bad=0；
  RSS 182.3→184.0MiB OK；exit=0 正常退出；重开库仅 28 个存活 SST（L1）。
- 云端 600s 复测（2026-11-30，soak_fix_linux_600.txt / _files.txt 归档）：
  同参数同目录（600s --keep /root/benchroot/soak600k）**RESULT: PASS**。
  compactions 11→76 全程增长（修复前冻结 24）；flushes 17,706；
  write=113,398 / read=212,751 ops/s、errors=0；sst_live 峰 916 后回落
  166@600s（修复前 8,901 失控）；收尾自然完成正常退出（修复前卡死强杀）；
  post-load handles=33、存活 SST 25；live/reopen bad=0；RSS 253.2→257.4MiB、
  句柄 650→413 趋势 OK。保留库 25 SST×约2.1MB + MANIFEST 78,911B + WAL 0B
  ≈50MB；Recover 551 records loaded=25/25 missing=0。
  io_uring 权限受限走 thread-pool 回退（与基线一致，非缺陷）。
- 云端 1h 档：待复测取完整尾段后定案（判定标准见 docs/Linux云端测试流程.md §5.2）。

## 七、修复性质说明（对照用户约束「从根本上修复，而非策略调整/参数变动/性能降级」）

本修复是**算法复杂度层面的根因消除**，不是让缺陷不复现的规避手段：
1. 停摆的直接根因是线性 k 路归并的 O(k²) 总开销与逐文件版本登记的
   O(n² log n) 开销。修复把生产路径换成 O(k log k) 堆归并（P1 已实现并
   经字节一致验证的正确算法，此前被默认关闭）与 O(n log n) 批量登记。
   复杂度降阶后「越堆越慢、越慢越堆」的正反馈从机制上被切断。
2. **未做任何策略调整**：level0_trigger、clean-cut 扩张、L0 全量归并语义、
   compaction 调度、背压三档阈值、max_file_size/层容量全部原样未动。
3. **未做性能降级**：没有加限速/睡眠/降并发；堆归并严格快于线性扫描，
   批量登记严格快于逐文件刷新；600s 复测 write≈55,335 ops/s、read≈332,755
   ops/s，与修复前短档同量级，无吞吐损失。
4. **输出等价**：堆/线性两条路径输出 SST 逐字节一致（test_p1 守护）；
   批量登记最终布局与逐文件路径逐项一致（新增守护测试）；磁盘格式零变化。
5. 线性路径代码保留仅作显式 A/B 回退（LSM_HEAP_MERGE=0 才会走到），
   生产默认不再经过缺陷算法；这不是「调参掩盖」，而是正确算法转正。
6. 遗留未改项（背压文件数维度、L0 输入分批）属吞吐/写放大优化而非本缺陷
   根因，且涉及行为变更，按约束不以它们作为停摆的修复手段，留独立轮评估。