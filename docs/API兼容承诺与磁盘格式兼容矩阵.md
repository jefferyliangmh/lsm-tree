# API 兼容性承诺与磁盘格式兼容矩阵

版本：v2.1 候选（2026-12-05）。

## 1. API 兼容性承诺

### 1.1 稳定公有接口（语义不变承诺）
以下接口自 v2.0 起语义稳定，v2.1 仅增不改：
- `DB(Options)` / `OpenReadOnly` / `~DB`
- `Put/Delete/Get/Write`（含 WriteOptions 重载）、`Flush/Compact`
- `GetSnapshot/ReleaseSnapshot`、`CreateCheckpoint`、`NewIterator`
- `GetStats`、`GetProperty`（新增）、`SetBackgroundWriteRate`（新增）
- `Options` 既有字段默认值变更须有实测依据并文档化（本轮：
  immutable_stop_threshold 4→8、wal_sync_interval_us 0→10000，均附实测）。

### 1.2 v2.1 新增（向后兼容，纯增量）
- D.1 `Options::logger` / `log_path`（默认空=stderr 旧行为）
- D.2 `DB::GetProperty` + `lsm_dump` 工具
- D.3 `Options::background_error_handler`（默认空=不通知）
- C.2 `background_write_rate`（默认 0=不限速）、C.3 pending 观测字段
- 新增字段默认值均保持改造前行为（默认关/零开销），旧代码无需改动。

### 1.3 契约（调用方须遵守）
- logger / background_error_handler 回调内**禁止再入 DB 写接口**；须线程安全。
- `WriteOptions.sync=true` 显式按批落盘**绝不被预算模式静默降级**（B.2）。
- 迭代器/快照的 Slice 生命周期：跨 Next 保存须拷贝（k 路归并键已内部稳定存储）。
- DB 析构前不得删除 db_path（后台线程 join 后才可清理）。

## 2. 磁盘格式兼容矩阵

| 格式 | 当前版本 | 布局要点 | 兼容承诺 |
|---|---|---|---|
| WAL | v2 | 外层头 8B（u32 len 最高位=v2 标志 \| u32 crc32c(payload)）；payload=marker(0xFF)+version(2)+type+u64 seq+u32 klen+u32 vlen+key+value（头 19B） | 读端兼容 legacy（无 v2 标志）；v2 字节序列逐字节不变（direct_encode 守护） |
| MANIFEST | tag1-6 | VersionEdit 追加日志；tag6=每文件末序号（C3）；记录数/字节达阈值重写快照 | 旧编码（无 tag6）逐字节不变；孤立 tag6 判损坏 |
| SST | footer 44B | DataBlock+5B trailer(1B 类型+4B crc32c)；Bloom；Index(u32 klen\|u64 off\|u64 size\|ikey)；footer 前 36B 有效+8B 保留清零；kSSTMagic=0x4c534d53 | footer/trailer/index 布局固定（test_p1 逐字节守护）；批收尾(FinishUnsynced+SyncAndClose)产出字节与 Finish 完全一致 |
| CURRENT | 文本 | "MANIFEST-<号>"，tmp+Sync+Rename+SyncDir 原子切换 | 不变 |

### 2.1 格式演进规则
- 任何磁盘格式变更必须：① 读端兼容旧版本；② 有逐字节守护测试；
  ③ 本文档矩阵同步更新。
- C.5 块压缩（待引入 LZ4/Zstd）将新增块压缩类型字节，trailer 类型位
  扩展，读端按类型分派——引入时须保持未压缩块字节不变。

## 3. 中文注释同步
库本体注释全中文（平台分支仅 port/port.h 与 CMakeLists.txt）；新增接口
（logger/GetProperty/background_error_handler）注释含契约与线程安全说明。
零改动校验流程沿用（注释变更不影响磁盘字节，test_p1 守护）。