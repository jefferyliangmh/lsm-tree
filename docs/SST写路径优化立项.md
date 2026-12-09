# SST 写路径优化立项（框架开销定位 + 实施方案）

> 状态：立项入档，待实施（2026-12-09）
> 关联：compaction settle 慢 2.6× 的根因定位（见 A/B matched 输出 `settle_s our 1.56s vs rocks 0.60s`）

## 一、背景与结论摘要

A/B 基准 matched 口径下，本库 `settle`（Flush + Compact 排空）比 RocksDB 慢约 2.6 倍。逐层定位后确认：

**根本原因不是调度、不是磁盘、不是单一编码热点，而是「写 SST 的逐条框架开销 + 大缓冲累积」**——纯 memcpy 约 794 MB/s，BlockBuilder 编码本身约 735 MB/s（8% 开销），而完整 TableBuilder 只有 89 MB/s（对比 RocksDB 约 212 MB/s）。

## 二、定位过程（实测数据）

### 2.1 逐层隔离（临时微基准，非 ab 基准，已清理）

| 层 | 吞吐 | 相对 memcpy |
|---|---|---|
| 纯 memcpy（append 到 string） | 794 MB/s | 基准 |
| 纯读 iterator（顺序 Next） | 582 MB/s | 读不是瓶颈 |
| BlockBuilder 完整编码，buffer 累积 112MB 不 Reset | 509 MB/s | −36%（「大 buffer 累积」假象） |
| BlockBuilder + `CurrentSizeEstimate` + `Reset`（buffer 保持 4KB） | **735 MB/s** | **−8%（真实编码开销）** |
| 完整 TableBuilder | 89 MB/s | −89% |

### 2.2 跳过各环节的增量（`#ifdef` 探针实测，已还原）

| 跳过项 | 吞吐 | 相对 baseline |
|---|---|---|
| baseline（完整） | 89.3 MB/s | — |
| 跳 CRC | 91.7 MB/s | +2.7% |
| 跳 bloom（`bloom_key_buffer_` 累积） | 100.8 MB/s | +13% |
| 跳编码（varint/前缀/last_key） | 86.1 MB/s | −3.6%（buffer 变大→切块更频） |
| 跳写盘（AppendAt no-op） | 93.8 MB/s | +5% |
| 合并 body+trailer 一次写 | 89.2 MB/s | 0% |
| 全跳（编码+CRC+bloom） | 110 MB/s | +23% |
| 全跳 + 不写盘 | 103 MB/s | +16% |

### 2.3 结论

- 没有任何单一环节 >15%，**逐条 Add 的调用链 + 32000 次切块元数据 + bloom 大缓冲累积 + Finish 的叠加**吃掉 8 倍吞吐；
- 「大 buffer 累积」是隐蔽杀手：BlockBuilder buffer 保持 4KB 时 735MB/s，累积 112MB 时掉到 509MB/s；`bloom_key_buffer_` 同样累积 112MB（跳 bloom 直接 +13%）。

## 三、RocksDB 为什么快（代码对比）

对照 [RocksDB block_builder.cc](https://sources.debian.org/src/rocksdb/5.17.2-3/table/block_builder.cc/) 与 [#9040](https://github.com/yoori/rocksdb/commit/f1b8c3905e57abaeed26763fefeb9af24caa0c9d)：

| 方面 | 本库 | RocksDB |
|---|---|---|
| last_key 跟踪 | 每条无条件 `last_key_.assign(key)` | 仅 `use_delta_encoding_` 时 assign；#9040 由上层传已知 last_key |
| 大小估算 | 每条调 `CurrentSizeEstimate()` | 成员 `estimate_` 增量：`estimate_ += buffer_.size()-curr_size` |
| varint 编码 | 3 次 `PutVarint32` | 1 次 `PutVarint32Varint32Varint32` |
| shared 前缀 | 逐字节 `while` 比较 | `Slice::difference_offset` |
| bloom/filter | 累积 key 副本 112MB 再 `HashBatch` | 逐 key 直接哈希，不累积 |

## 四、实施方案（实施顺序 1→4，磁盘格式均不变）

### 1. bloom 改为逐 key 哈希（不累积副本）——收益最大

- **现状**：`TableBuilder::Add` 每条 `UserKeyOf` + `bloom_key_offsets_.push_back` + `bloom_key_buffer_.append`，Finish 时 `HashBatch` 批量。
- **方案**：`Add` 内直接 `bloom_.AddKey(user_key)`（逐 key 哈希），删除 `bloom_key_buffer_` / `bloom_key_offsets_` 两个成员与 `Finish` 里的 `HashBatch`。
- **预期**：+13%（实测跳 bloom）。
- **风险**：失去 `HashBatch` AVX2 批处理；但逐 key 哈希函数可单独 SIMD。**磁盘字节一致**（`HashBatch`+`AddRaw` 与逐 key `AddRaw` 产生相同位图，需用 test_p1 逐字节回归确认）。

### 2. BlockBuilder `estimate_` 增量维护

- **现状**：每条 `CurrentSizeEstimate()`（函数调用 + `buffer_.size()+restarts_.size()*4+4`）。
- **方案**：加 `estimate_` 成员，`Add` 末尾 `estimate_ += buffer_.size()-curr_size`，`Reset` 重置，`CurrentSizeEstimate()` 返回 `estimate_`。
- **预期**：+1~3%（每条省一次函数调用链）。
- **风险**：无（O(1) 等价，需验证 estimate 与旧口径逐字节一致）。

### 3. last_key 条件跟踪（减少拷贝）

- **现状**：`BlockBuilder::Add` 每条 `last_key_.assign(key)`（前缀压缩基准）。
- **方案**：对照 RocksDB #9040——`use_delta_encoding` 恒为 true（本库磁盘格式锁定前缀压缩），但优化 `last_key_` 更新为「复用/最少拷贝」，或由 `TableBuilder` 层传入已知末键避免重复存储。
- **预期**：+1~3%。
- **风险**：前缀压缩是磁盘格式（test_p1 守护），**不可关闭 delta**，只能优化拷贝方式。

### 4. varint 三合一编码 + shared 前缀 `difference_offset`

- **现状**：3 次独立 `PutVarint32`；shared 前缀逐字节 `while`。
- **方案**：合并为一次 `PutVarint32Varint32Varint32`；shared 用 `Slice::difference_offset`（memcmp 友好）。
- **预期**：+2~5%。
- **风险**：无（字节序列一致）。

## 五、实施纪律（分析测试先行）

1. **先测基线**：每个方案实施前，先跑写吞吐微基准 + 记录当前值（确立对照）；
2. **独立提交**：每项单独 commit，附实测前后吞吐对比；
3. **三重验证**：
   - 回归 `ctest` 26/26（含 test_p1 磁盘格式逐字节守护）；
   - 写吞吐微基准（N=160 万，value=64B）；
   - 模型一致性（ReadBackVerify：写完读回 260 万键 `missing=0 wrong=0`）。
4. **磁盘格式零变更**：四项均为编码路径的等价优化，字节序列不变，test_p1 必须全绿。

## 六、预期总收益与边界

- 四项叠加预期把写 SST 从 89 MB/s 提到 **150~250 MB/s**（settle 相应从 1.56s 逼近 0.6~1.0s）；
- **追不平 RocksDB 212MB/s 的全部差距**——其余是 SIMD 前缀压缩、并行压缩、更精简的 BlockBasedTableBuilder 状态机等架构级差异，属后续独立项。
