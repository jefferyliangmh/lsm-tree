# Options 默认值调优盘点（2026-12-05）

范围：include/lsm/options.h 全部字段。已评估项列结论与依据，未评估项
标注本轮实测计划。sync_wal=true 路径单列重点节。

## 1. 已评估（本轮跳过，依据见对应文档）

| 参数 | 默认 | 结论与依据 |
|---|---|---|
| memtable_bytes | 16MiB | 3× 收益主杠杆；64MiB RSS 峰值过高（写性能分析.md）；本轮再证 +42%/p99-40% |
| memtable_entries | 100000 | 与 16MiB 配套；本轮清理基准 35000 遗留覆盖 |
| level0_trigger | 4 | 统一口径沿用；smallbase 实验证明浅层过小诱发 intra-L0 churn |
| max_bytes_for_level_base | 64MiB（基准 256MiB） | smallbase（16MiB）实测负收益；256MiB 为基准口径非库默认 |
| max_bytes_for_level_multiplier | 10.0 | 标准 leveled 几何级数，未单独 A/B（结构参数，改动影响全局布局） |
| max_file_size | 2MiB（基准 16MiB） | 基准口径 16MiB 减少碎文件；库默认未单独 A/B |
| immutable_slowdown_threshold | 2 | l0_slowdown 守护用例覆盖 |
| **immutable_stop_threshold** | **8（本轮 4→8）** | 慢态根因修复：慢轮 stops 287→0-24，五轮中位 421k（DownForce决策与写放大治理实测.md） |
| write_slowdown_delay_ms | 1 | l0_slowdown 用例守护（1ms/档，上限 5ms） |
| compaction_style | kLeveled | 本轮实测 tiered 本负载 WA 不降反升、hybrid 低于 leveled 快态 |
| tiered_fanout | 4 | 随策略评估（tiered 不做默认） |
| flush_threads / parallel_flush_builders | 1/1 | 批收尾后 4/5 轮占优但中位 +1% 不显著，维持可选（写优化-候选实测与flush重构.md） |
| max_parallel_compactions / compaction_threads | 1/1 | C.1 实测 +3%；本轮冲突率 0% 证明并行空间有限 |
| max_compaction_backlog | 2 | 背压守护用例覆盖 |
| pipelined_compaction_io | false | 热缓存上整表预取比同步读慢约 3 倍，输出字节相同 |
| compaction_heap_merge | true | 1h soak 实证线性路径停摆，字节一致守护 |
| background_write_rate | 0 | C.2 令牌桶已实现+用例，默认不限速 |
| write_buffer_bytes | 64KiB | 3.3× 主杠杆；本轮矩阵 256K 负收益/1M 不稳定，维持 64K |
| wal_spin_ns | 12000 | 3.6× 收益（cv 护航队列 77µs→4µs） |
| wal_direct_encode | true | 纯收益字节不变 |
| lock_free_backpressure | true | 纯收益 |
| async_rotation_io | true | 轮转 I/O 移出写锁；本轮 rotation 仅占 1-3% |
| memtable_type | kSkipList | 分片并发写，memtable_lock 恒 0 |
| memtable_shards | 0（自适应） | ComputeOptimalShards 按预算/核数 |
| filter_kind | kStandardBloom | C5 评估：自适应/学习式收益场景受限，保持标准 |
| bloom_bits_per_key | 10 | ≈1% fpr 标准值 |
| use_bloom | true | 读放大关键 |
| max_wal_bytes | 64MiB | C5 已评估（限制重放体量） |
| manifest_compaction_records/bytes | 1024/1MiB | MANIFEST 治理用例覆盖 |
| file_number_reservation_size | 256 | 摊薄元数据写，崩溃空洞无害 |
| bg_interval_ms | 50 | 兜底巡检；stop 唤醒已改事件驱动（#18/#19），50ms 非热路径 |
| collect_write_path_stats | false | 热路径零测量开销 |
| wal_recovery_mode / manifest_recovery_mode | 容忍尾部/严格 | B.1/B.5 语义参数非性能参数 |
| hybrid_* / l0_compaction_oldest_n / disable_intra_l0 | — | C3/C5 已评估或内部字段 |
| index_interval | 16 | 未被消费（保留扩展位） |

## 2. 本轮清理：基准遗留 4MiB 覆盖 → 库默认

- bench_mt.cpp / bench_io_account.cpp / bench.cpp / lsm_tune.cpp：
  移除 memtable_entries=35000 / memtable_bytes=4MiB 覆盖，用库默认
  16MiB/100000。小表口径经 LSM_MEMTABLE_* 显式注入。
- bench_external_compare.cpp **有意保留 4MiB**：LevelDB/RocksDB 侧同为
  4MiB 写缓冲，公平对照口径（已加注释）。

## 3. sync_wal=true 重点盘点

严格模式（sync=on 且两预算=0）每批返回前 fsync，被本机 fsync
p50≈2.3ms 物理钉死（disk_raw 实测）——单写者吞吐上限 ≈ batch/2.3ms，
代码无法突破，只能靠聚批摊薄。

| 参数 | 默认 | 状态 |
|---|---|---|
| sync_wal | false | 语义选择非调优项（持久性契约） |
| wal_sync_interval_us / wal_bytes_per_sync | 0/0 | 预算模式已实现+sync_budget 用例；默认严格是持久性最强口径，不默认放宽 |
| **wal_group_commit_us** | **200µs** | **未决**：分支笔记明确"是否收紧到 10µs 留待实测"。自适应停增即止已修（固定睡满缺陷），但窗口上限值未 A/B。本轮 so_* 矩阵：0/50/200/1000µs |
| **wal_preallocate_bytes** | **1MiB** | 方向已确认有效（降 fsync 元数据成本），粒度未单独 A/B。本轮：0/1MiB/4MiB |
| write_buffer_bytes | 64KiB（严格模式强制 0） | 已评估：严格路径传 0 避免多一次拷贝，语义正确 |

### 3.1 严格模式聚批/预分配实测（so2_*，8线程×16万写，首轮）

| 组 | ops/s | 相对 base |
|---|---|---|
| base（group=200µs, prealloc=1MiB） | 1006 | — |
| group0（聚批关） | **1637** | **+63%** |
| group50 | 1081 | +7% |
| group1000 | 957 | -5% |
| prealloc0（预分配关） | 1157 | +15% |

首轮趋势：聚批窗口越大吞吐越低——本机 fsync 2.3ms 期间写者自然
积压，leader 刷完即有下一批，**主动等待纯属浪费**；预分配关闭反而
略快（1MiB 粒度对本机收益不明）。base p50=4.6ms、max=56s（尾刺）。
（第 2/3 轮因转向预算模式实测而中止，首轮趋势与物理分析一致。）

### 3.2 预算模式（用户引导重点：interval=0 默认性能差）

options.h 注释明示："落盘约 1ms 的盘上建议 10000：写者大部分时间
不被 fsync 堵住，掉电窗口约 10ms"。本机 fsync p50≈2.3ms，最优
interval 需实测（sb_* 矩阵：1000/5000/10000/20000µs + bytes256k）。

语义权衡（注释明示，非静默降级）：预算模式进程崩溃不丢已返回写，
**掉电最多丢未刷完段**；显式 WriteOptions.sync=true 仍返回前 fsync
（B.2 契约，test_write_options case7/8 + test_sync_budget 守护）。

### 3.3 预算模式实测（sb_*，8线程×16万写，3 轮交错中位）

| 组 | ops/s（中位） | 写延迟 p50 | 相对严格 |
|---|---|---|---|
| strict（interval=0） | ~1145 | 4.9ms | 1× |
| int1000（1ms） | ~18798 | 21µs | 16× |
| int5000（5ms） | ~38773 | 20µs | 34× |
| **int10000（10ms，注释建议）** | **~58597** | **17µs** | **51×** |
| int20000（20ms） | ~41549 | 24µs | 36× |
| bytes256k（按字节） | ~49606 | 19µs | 43× |

**结论：interval=10000（10ms）最优**——与 options.h 注释建议值一致，
本机 fsync 2.3ms 下 10ms 窗口让后台封口充分聚批又不积压。20ms 反而
下降（段过大、封口 fsync 变重）。

**落地决策：`wal_sync_interval_us` 默认 0→10000**（sync_wal=true 时
生效；sync_wal=false 时本值被忽略，不影响默认 sync=off 路径）。
- 语义权衡（注释明示）：掉电窗口≈10ms；进程崩溃不丢已返回写；
  显式 WriteOptions.sync=true 仍返回前 fsync（B.2 契约不变）。
- **依赖严格语义的测试已显式固定 interval=0**：test_wal_recovery
  （case5/6/7 精确构造尾部损坏）、crash_worker/test_crash（确认即持久化）、
  test_p1 case4（每批真正落盘）、test_write_options case3（OR 语义故障
  注入）、test_lsm 代际重启/跨代际同键。test_sync_budget 本就显式设值。

## 4. 未评估（非 sync 路径，本轮范围外，记录备查）

| 参数 | 默认 | 备注 |
|---|---|---|
| block_size | 4096 | 读 I/O 单位；扫描/点查权衡，需读负载矩阵 |
| block_restart_interval | 16（基准 8） | 块内二分/压缩率权衡；基准用 8 未单独 A/B |
| block_cache_capacity | 64MiB（基准 512MiB） | 命中率决定读延迟；按工作集定，无普适最优 |
| block_cache_shard_bits | 4（基准 8） | 多线程 LRU 锁争用；8 线程下 256 片预期更优，待读矩阵 |
| bloom_target_fpr/bits_min/bits_max | 0.01/4/16 | 自适应策略参数，随 filter_kind 评估 |
| max_levels | 7 | 结构参数 |