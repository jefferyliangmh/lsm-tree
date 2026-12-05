# 写延迟尾部（max）归因与 stop 唤醒机制验证

日期：2026-12-05。起因：bench_mt 的 MT-WRITE/READ/MIXED-LAT max 达 25-150ms，
p50/p95/p99 均正常（3-10µs / 5-11µs / 7-153µs）。

## 一、延迟采样口径

bench_mt 的 1/64 抽样包裹**完整 db.Put()/db.Get() 调用**（bench_mt.cpp:295-309），
含背压等待、WAL 排队、轮转。max 会把"恰好撞上等待的那次操作"的全部等待计入。

## 二、主流引擎对照（已核验）

- LevelDB `MakeRoomForWrite`：`background_work_finished_signal_.Wait()` 纯谓词等待，
  后台完成时 SignalAll，无超时轮询。
- RocksDB：`bg_cv_.Wait()`（InstrumentedCondVar）纯谓词等待；官方文档明确 stop 时
  线程可被无限期阻塞直到后台腾出空间。
- Pebble：memTableFlushed 条件等待，同为事件驱动。
- 来源：RocksDB Write Stalls 官方文档（bookstack 6.14 已抓取）、LevelDB 源码解析
  （huliujia.com/blog/056e5fe63f）、Pebble 源码剖析（zhuanlan p/465547290）。

## 三、先验后补：方案 B（50ms→1ms 兜底）实测——无收益，已回滚

**假设**：50ms 兜底轮询把写 max 钉在几十 ms。
**实测**（lat_diag=基线，lat_planb/r2/r3=1ms 兜底，同机同参数）：

| 指标 | 基线 50ms | 1ms 三轮 | 结论 |
|---|---|---|---|
| 写 max | 104.6ms | 49.6 / 153.6 / 97.4ms | 无改善（方差内） |
| 写吞吐 | 207.8k | 178.9 / 190.1 / 169.3k | 略降 |
| stops 计数 | 138 | 410 | 膨胀 3×（每次超时重查谓词重复计数） |

**归因纠正（关键）**：`wait_for(lk, 50ms, 谓词)` 在收到 notify_all 时**本来就即时
唤醒**，50ms 仅在丢通知时兜底。正常路径早已事件驱动，缩短兜底对 max 零收益。

**写 max 的真正来源**：flush 本身耗时（BG-FLUSH avg 40-90ms）。写者撞上 stop 后
必须等 flush 完成腾出容量，这段等待=flush 实际耗时，与唤醒粒度无关。读 max 同理
来自后台 flush/compaction 与前台读的磁盘争用 + OS 调度。

## 四、方案 A（纯谓词 wait）评估——不实施

stop 档已是事件驱动即时唤醒，改纯 wait 的唯一差异是去掉丢通知兜底：
- 正常路径零收益（唤醒时机不变）。
- 需补 commit 失败通知点（AppendEditLocked 在 versions_.mu_ 下置位，不通知
  memtable_cv_），否则纯 wait 有永久挂死风险。
- 按"无实测收益不动"原则不实施。50ms 兜底保留（防丢通知，代价仅丢通知时多等 50ms）。

## 五、真正压尾部的方向（供后续）

1. **更快 flush**：并行 flush 构建（LSM_PAR_FLUSH>1）缩短单次 flush 耗时 → 直接
   缩短 stop 等待。需权衡长稳资源趋势（此前 soak_f1/f2 句柄/RSS 告警）。
2. **更大 memtable / 更高 stop 阈值**：减少 stop 触发频率（治本，已默认 16MiB）。
3. **C.2 后台限速**（已实现默认关）：限制 flush/compaction 带宽，减少与前台读争用，
   压读 max。
4. 本机消费级 SSD fsync 抖动（p50≈2.3ms / p99≈38ms）是物理边界，软件无法逾越。

## 六、结论

p50/p95/p99 正常且优秀；max 25-150ms 是"撞上 flush/背压的偶发尾部"，可解释、
非 bug。stop 唤醒机制已是事件驱动（与主流引擎一致），50ms 兜底不是 max 主因，
维持现状。压尾部应从 flush 耗时与 stop 频率入手，而非唤醒粒度。