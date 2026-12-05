# advanced 套件间歇崩溃（0xc0000409）根因与修复

日期：2026-12-05。现象：lsm_test_advanced 约 10% 概率崩溃，退出码
0xc0000409（STATUS_STACK_BUFFER_OVERRUN/fastfail），崩溃用例不固定
（seq=192/200/7000 附近均出现过），单跑常过、全量易崩。

## 定位过程（三层诊断）

1. **terminate 钩子**：`std::set_terminate` + `_set_invalid_parameter_handler`
   抓到真实来源——`std::terminate reached, exception: operation not permitted`。
   即 **EPERM 的 std::system_error 从未捕获路径逃逸**，不是栈溢出。
2. **栈回溯**（CaptureStackBackTrace + dbghelp）：异常从裸线程根部逃逸
   （BaseThreadInitThunk 直接上层），抛出帧 `std::_Throw_system_error`
   （无路径参数的 system_error，errc 直抛）。
3. **MAP 符号解析**（/MAP + /Ob0 + /OPT:NOICF 消除内联与折叠干扰）：
   抛出点落在 `std::unique_lock<std::mutex>::unlock` ——**对未持有的
   mutex 调 unlock，MSVC STL 抛 EPERM**。

## 根因：C.1 并行归并的双重解锁竞态（UB）

`CompactLocked` 并行 Run 段（及前台 Compact 排空循环）用**第二个**
`unique_lock(compaction_mu_, defer_lock)` 接管已被外层
`TimedCompactionLock.lk` 持有的 mutex：

```
外层 lk.lock()  → owns_=true
parallel_lk(defer_lock).unlock()  → 物理放锁，但外层 owns_ 仍 true
... 并行 Run（其他线程此刻可拿锁）...
parallel_lk.lock()  → 若其他线程已抢先持锁则阻塞/交错
两守卫析构 → 各自认为自己是所有者 → 双重解锁同一 mutex
```

双重解锁是未定义行为：多数时候静默，约 10% 概率 unlock 时 mutex
状态已非本线程持有 → MSVC STL 抛 `system_error(EPERM)` → 线程无
catch → terminate → fastfail 0xc0000409。崩溃用例不固定正是因为
竞态窗口取决于后台归并/前台排空的交错时序。

该缺陷由 C.1 并行归并（f679abc）引入；此前"TimedCompactionLock
双重解锁风险改 defer_lock"的修正只消除了静态双析构，未消除
"外层 owns_ 不感知物理放锁"的动态竞态。

## 修复（单一所有权原则）

1. **TimedCompactionLock 迁移至 db.h 私有区**，新增
   `UnlockForParallelRun()/RelockAfterParallelRun()`——直接操作
   守卫自身的 lk，owns_ 与物理状态始终一致。
2. `CompactLocked(TimedCompactionLock* owner, bool drain)`：并行段
   经 `owner->UnlockForParallelRun()/Relock...` 放/回锁，**删除第二个
   defer_lock 守卫**；前台 Compact 排空循环同样经外层 lk。
3. 三个调用点（析构收尾/后台工单/前台 Compact）统一传守卫；
   析构收尾从裸 lock_guard 改为 TimedCompactionLock（顺带补齐计时）。

## 纵深防御（同轮加固，非根因但杜绝同类逃逸）

- 并行归并 runners 线程体 try/catch → 异常转工单失败状态；
- WAL SyncLoop 线程体 try/catch → 记粘性错误停线程；
- ThreadPool::Worker 任务执行 try/catch → 记录后继续消费；
- 测试清理全部改 ec 版 + 短重试（CleanupDir），目录枚举改 ec 版
  （Windows 句柄延迟释放/扫描器瞬态占用的 EPERM 不再抛异常）。

## 验证

- 修复前：20 次复跑 2-5 次崩溃（~10-25%）。
- 修复后（/Ob0 诊断口径）：**30/30 零崩溃**。
- 正常编译口径：30 次复跑 **0 崩溃**（1 次断言失败 exit=1，另案排查
  时序敏感断言）；随后 20 次复跑 0 崩溃 0 断言失败；全量回归
  **16/16 绿**（ctest_racefix.txt，121.8s）。

## 教训

- `unique_lock(defer_lock)` 接管**已被其他守卫持有**的 mutex 是
  危险模式：unlock 不通知原守卫，所有权账本分裂。临时放锁必须
  经原守卫自身的 lk（或 release() 显式转移）。
- 0xc0000409 不一定是栈溢出：MSVC 下未捕获异常/无效参数都走
  fastfail 同一码值，terminate 钩子是低成本第一诊断手段。
- ICF/内联会折叠符号误导栈解析，精确诊断需 /Ob0 + /OPT:NOICF + /MAP。