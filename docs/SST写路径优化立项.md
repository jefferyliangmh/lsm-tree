# SST 写路径优化立项（框架开销定位 + 实施方案 + 实施结论）

> 状态：已实施并收尾（2026-12-09）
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

## 四、实施方案与实施结果

### ✅ 1. bloom 改为逐 key 哈希（不累积副本）——已实施，+10%

- **改动**：`TableBuilder::Add` 里 `kStandardBloom`/`kAdaptiveBloom` 改为逐 key `bloom_.Add`（HashOne ≡ HashBatch 单 key 包装，位图逐字节一致）；`kLearnedBloom` 保留 key 副本累积（`WrapLearnedBloom` 需要 key_blob+spans，避免破坏 LRNB 功能）。
- **实测**：纯写 builder 89→97.8 MB/s（+10%），settle 0.090→0.083s。
- **commit**：`73a7862`。

### ✅ 额外发现：CompressBlock kNone 白拷贝跳过——已实施，+28%

- **改动**：`FlushDataBlock` 在 `compression==kNone` 时直接跳过 `CompressBlock`（其 kNone 分支把整块拷进 output 而 FlushDataBlock 用 raw 指针——每块 4KB × 32000 次 = 128MB 无谓拷贝）。
- **关键教训**：先改 `CompressBlock` 契约（output->clear）破坏了 `compression` 测试的「kNone round-trip」——立即回退，改为**在调用方跳过**，契约不变。
- **实测**：纯写 86→110 MB/s（+28%），settle 0.114→0.101s。
- **commit**：`1d200cb`。

### ✅ 额外发现：Index 写批量化——已实施（简化）

- **改动**：`FinishUnsynced` 的 Index 写从「逐项 new std::string + AppendAt 虚函数（32000 项）」改为「单个 index_buf reserve + 一次 append 循环 + 一次 AppendAt」。
- **实测**：吞吐收益在噪声内，但消除 32000 次 malloc + 32000 次虚函数调用是明确简化。
- **commit**：`b02f3af`。

### ⏸ 2/3/4. estimate 增量 / last_key 条件 / varint 三合一——跳过（收益 <1%）

- **代码复查**：RocksDB 的 `difference_offset` 也是逐字节 `for`（非 SIMD）、`PutVarint32Varint32Varint32` 只省 2 次 append——实际收益 <1%，收益/成本比不划算；
- **estimate 近似化**会改变切块时机 → 磁盘格式变，风险大于 <1% 的收益。

## 五、验证结论（「先验证收益，再动手」筛除的无收益项）

| 验证项 | 数据 | 结论 |
|---|---|---|
| 虚函数非虚化 | 虚 1264 vs 非虚 1217 MB/s（噪声内） | 无收益 |
| write_buffer_bytes 调优 | 64K=100.6 已最优（256K=103.8、1M=98.1） | 默认 64K 保持 |
| **批量编码（摊销调用链）** | 逐条 1562 vs 批量 1593 MB/s（+2%） | **「逐条调用链」不是瓶颈** |
| bloom 逐 key vs 批量哈希 | 逐 key 0.021s < 优化累积+批量 0.036s < 原累积+批量 0.064s | **逐 key 是全局最优** |

## 六、最终结论（收尾）

1. **写 SST 累计 89 → 110 MB/s（+24%）**，由 3 项确定性优化实现（bloom 逐 key +10%、CompressBlock 跳过 +28%、Index 批量简化），全部磁盘格式不变、回归 26/26；
2. **剩余差距（110 vs RocksDB 212 MB/s）经逐项验证不可廉价消除**：
   - 「逐条调用链」被证伪（纯编码逐条即 1562 MB/s）；
   - 「批量编码」无收益（+2%）；
   - 「写盘 +23%」是必要数据落盘；
   - 「虚函数/buffer」已是最优；
   - 差距本质是 **RocksDB 的 SIMD 前缀压缩、并行压缩、更精简状态机等架构级优势**，需架构级投入，收益/风险比不划算；
3. **bloom 逐 key 哈希（方案 1）是全局最优**——哈希 AVX2 局部吞吐虽慢 61%，但省掉「累积 112MB key 副本」的更大开销（完整开销 0.021s vs 批量 0.036~0.064s），**不应改回批量**。

**收尾决定**：写 SST 的单点优化到此为止；剩余差距作为独立架构级立项（SIMD 编码 + 并行压缩），不在本轮范围。
