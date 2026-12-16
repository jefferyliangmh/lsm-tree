# API 兼容性承诺与磁盘格式兼容矩阵

版本：v2.1 候选（2026-12-13）。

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
| MANIFEST | tag1-9（外层记录封装仍为 v2） | tag6=每文件末序号；tag7=WAL generation 事件（create/publish/obsolete/snapshot）；tag8=每段 durable size/last sequence；tag9=WAL tracking schema v2（u64 legacy_max_generation；v1 兼容 cutoff=0） | 新代码读取旧 tag1-6；旧二进制不识别 tag7-9，新元数据提交后不支持降级打开；未知 tag/action/schema、cutoff 改变、tracked generation 不大于 cutoff 或非法状态转移 fail-closed |
| SST | footer 44B | DataBlock+5B trailer(1B 类型+4B crc32c)；可选 Meta payload+5B trailer(type=0+CRC32C)；Bloom；Index；Footer 前 36B 有效+8B 保留区；kSSTMagic=0x4c534d53 | Footer 仍为 44B；无 Meta 文件与旧 DataBlock 字节不变；旧 Meta payload 紧邻 Bloom（无 trailer）仍可读；新 Meta 以 meta_end 与 bloom_off 相差 5B 识别并校验 CRC |
| CURRENT | 文本 | "MANIFEST-<号>"，tmp+Sync+Rename+SyncDir 原子切换 | 不变 |

### 2.1 格式演进规则
- 任何磁盘格式变更必须：① 新读端兼容旧版本；② 明确旧二进制是否能读取新格式（未知 tag 时不得假称可降级）；③ 有专项损坏注入/回归测试；
  ③ 本文档矩阵同步更新；固定 Footer 与既有 DataBlock 字节的逐字节守护继续保留。
- C.5 数据块压缩按 trailer 类型分派 LZ4/Zstd；类型 0 的未压缩块仍逐字节兼容。
- Meta block 载荷编码不变；新文件在载荷后增加既有 5B trailer（type=0 + CRC32C），
  Footer 的 meta_off/meta_size 仍指向载荷且不含 trailer。旧文件通过 meta_end == bloom_off
  识别为无 trailer，新文件通过 meta_end + 5 == bloom_off 识别为带校验 trailer。
- meta_off=0 仍保留为“无 Meta”标志；因此不含数据块但含 Merge/DeleteRange 元数据的 SST
  必须先写一个未被索引引用的前缀字节，以确保 Meta payload 的物理偏移非零。

## 3. 中文注释同步
库本体注释全中文（平台分支仅 port/port.h 与 CMakeLists.txt）；新增接口
（logger/GetProperty/background_error_handler）注释含契约与线程安全说明。
零改动校验流程沿用（注释变更不影响磁盘字节，test_p1 守护）。

### 2.2 MANIFEST WAL tracking 扩展（2026-12-15，已批准）

VersionEdit 新增 tag 7/8/9，细节见《WAL代际元数据与Reset事务化协议.md》第 10 节。tag 7/8/9 一旦写入，旧版本因不识别新 tag 无法读取该 MANIFEST；因此本项目承诺新代码读取旧 MANIFEST，不承诺新格式向旧二进制降级。legacy 数据库在首次升级时仍标记为 untracked/unverified，不能扫描当前 WAL 目录后伪造历史元数据。


### 2.3 WAL legacy cutoff

MANIFEST tag9 schema v2 在 version 后追加 u64 `legacy_max_generation`。新读端兼容 schema v1（按 cutoff=0 解释）；首次启用 tracking 时 cutoff 固定，后续 edit/snapshot 不得改变。低于等于 cutoff 的未跟踪 WAL 仅作为 legacy/unverified；高于 cutoff 的非空未跟踪 WAL 必须拒绝打开。cutoff 只能由显式升级/迁移时的历史边界确定，不能在普通 Open 中扫描目录后重新推断。


### 2.4 WAL Reset API 与 source compatibility（2026-12-16）

- WAL v2 与 MANIFEST tag 7–9 磁盘编码未因 transactional Reset 改变。
- `WAL::Reset()` 无参签名保留，但继续 fail-closed 返回 InvalidArgument；它不再删除旧 segment。
- 新增 `WAL::Reset(factory, replacement, retired_generation)`，要求外部 GenerationFactory 提供新 generation 的 MANIFEST kCreate 权威提交，并返回新 WAL 对象；`replacement` 输出必须为空，失败时保持为空。
- 调用方必须在外部写路径锁内调用 Reset 并替换 unique_ptr，所有写者取得/调用 WAL 指针也必须遵守同一把锁。内部高位关闭/低位计数 admission gate 排空已准入调用，但不替代 raw pointer 生命周期同步。
- MetadataCallbacks 增加 generation identity，同时保留旧的双 callback 构造形式；generation=0 仍代表 untracked/legacy，不能使用 transactional Reset。
- 这是公共 C++ API 扩展，不是磁盘格式变更。使用新重载的调用方必须遵守“先新代际 kCreate、再发布 replacement、旧代际等 replay floor 推进后再 obsolete/reclaim”的顺序。
