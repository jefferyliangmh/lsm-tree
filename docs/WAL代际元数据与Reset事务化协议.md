# WAL 代际元数据与 Reset 事务化协议

> 状态：实施设计（尚未代表代码已实现或测试通过）
>
> 基线：`correctness/integrity-gate-20261213b` 当前审查 HEAD
>
> 目标：关闭正确性审查台账 R-13（最高 WAL segment 丢失不可检测）与 R-15（Reset 多文件删除的部分成功会丢失已确认记录）。WAL v2 单条记录的字节格式保持不变。

## 1. 已确认的现状与问题

1. `DB::Open` 对 WAL 文件名按 generation、segment 排序，并拒绝可见的中间段缺失；但它只能检查当前目录中可见的文件，无法知道最高编号段是否曾经存在而后被删除。
2. `WAL::PrepareNextSegment` 会预建最多 8 个 segment，先创建文件、同步目录，再把句柄发布到内存池。当前没有持久化记录“已发布最高 segment”的独立证据。
3. `WAL::Reset` 在关闭写入准入并排空写者后，仍逐个删除同一 generation 的 segment。删除中途失败时，之前已删除的 segment 不可恢复；错误返回只能阻止继续写入，不能恢复被删除的已确认记录。
4. DB 的生产 MemTable 轮转不是调用 `WAL::Reset`：它创建新的 WAL generation，并在持锁提交区切换 WAL、MemTable 和 SuperVersion。该生产切换路径也必须纳入 generation 元数据协议，不能只修 WAL 独立方法。

## 2. DB 模式的权威 Generation 元数据

DB 模式不以 WAL 同目录的 `.meta` / `.sync` sidecar 作为权威事实来源。当前实现以 MANIFEST 为唯一权威锚点，VersionEdit tag 7/8/9 分别记录 generation lifecycle/high-water、durable byte+sequence boundary 和 tracking schema/legacy cutoff。

- Tag 7：`u64 generation + u8 action + u32 segment`。
- Tag 8：`u64 generation + u32 segment + u64 durable_size + u64 last_sequence`。
- Tag 9：`u32 schema_version + u64 legacy_max_generation`。

Tag 7 action：
- `kCreate`：generation 的 segment 0 已创建、文件 Sync、目录操作完成；对应 MANIFEST edit 持久化后才允许构造/发布活动 WAL。
- `kPublishSegment`：连续发布预建 segment 范围；不允许跳号或重复覆盖已提交 high-water。
- `kObsolete`：replay floor 已持久化推进后，将旧 generation 标记为 obsolete。
- `kSnapshot`：仅用于 MANIFEST 全量快照重建 generation 状态。

Tag 8 durable boundary 必须对应一个完整 WAL record 前缀，记录最后已确认的 byte length 与真实最后 sequence。边界长度和 sequence 必须同时单调推进；重复的同一稳定边界允许幂等。非空 WAL 文件若没有可解释的 sequence boundary，不能被强 Sync 确认。

Tag 9 的 cutoff 将未受 MANIFEST 跟踪的历史 generation 明确留在 legacy/unverified 域。cutoff 首次启用后不可随普通 Open 重新扫描目录而改变；所有新 tracked generation 必须严格大于 cutoff。MANIFEST 是 DB 模式的独立锚点，CRC 只保护记录内容，不允许通过当前目录扫描补造缺失事件。

### 2.1 已放弃的 sidecar-only 方案

早期设计曾提出 generation `.meta` 与逐段追加式 `.sync` journal。该方案因 sidecar 可以整体删除/回退、CRC 无法证明其存在性而被否决。它们目前不是生产协议的一部分，也不能作为恢复判断的依据。除非未来引入独立锚定与一致性证明，否则不得仅靠 sidecar 解决 R-13。

### 2.2 锁序与提交边界

WAL callback 不能在 `io_mu_` / `mu_` 临界区内直接持久化 MANIFEST，以免引入 WAL→VersionSet 与 DB 写锁的反向锁序。当前 WAL 在完成文件 I/O 后调用 metadata callback；DB 侧以 `wal_metadata_mu_` 串行化对应的 VersionSet edit。提交失败必须转成 WAL sticky error / DB fail-closed，不能把 WAL 文件 Sync 成功误报为端到端 durable success。

## 3. Segment 发布顺序（当前实现）

1. 在 `segment_prepare_mu_` 下确定连续的 segment 编号，并在任何文件创建前预留 `segment_pool_` 与局部准备容器容量。
2. 以最终 segment 路径调用 `NewAppendableFile`，采用不截断语义；将句柄包装后对新段文件执行 `Sync()`。
3. 对 generation 目录执行 `SyncDir`。POSIX 目录 fsync 成功才构成目录项持久化证明；Windows 明确 unsupported 的目录 flush 目前只能按平台 best-effort 能力记录，不能称为 POSIX 等价保证；其它错误必须传播。
4. 调用 WAL metadata callback，将连续 high-water 事件通过 MANIFEST Append+Sync 提交。
5. 只有 MANIFEST 提交成功后，才在 `io_mu_` 下将句柄发布到 `next_` / `segment_pool_`。发布前若内存状态与已提交编号不一致，进入 sticky corruption 状态，并保留 MANIFEST 已引用文件，不得删除。

当前实现没有采用早期草案中的临时文件 Rename 流程，而是直接创建最终路径的空文件。其安全前提是：在 MANIFEST high-water 提交之前，写路径绝不能使用该文件；因此崩溃遗留的未提交对象必须为空。恢复允许忽略可证明为空的未发布孤儿；非空未跟踪文件必须 fail-closed。任何代码路径若可能在 high-water commit 前向该文件写入数据，均违反协议。

DB 创建新 generation 的顺序是：创建唯一 generation 的 segment 0 → 确认文件长度为 0 → 文件 Sync → 关闭创建句柄 → SyncDir → MANIFEST tracking marker / kCreate（必要时同时设置初始 LogNumber）持久化 → 构造 WAL 对象。若 MANIFEST 提交状态不确定，DB 必须冻结并要求重开，不能继续写入。

## 4. 恢复校验与旧格式兼容

DB Open 必须以 MANIFEST tracked-generation 集合为准：

1. 对仍在 replay 范围内的每个 active generation，segment 0..high-water 必须全部存在，不能只检查中间编号；最高段缺失同样拒绝。
2. 文件实际长度不得小于 MANIFEST durable_size；WAL parser 必须完整验证 durable boundary 内的 record header、payload、CRC、record boundary 和最后 sequence。
3. durable boundary 之后的完整记录属于未确认窗口，可以按 WAL 恢复策略解析；尾部半写按对应 recovery mode 处理，但不能越过或破坏已确认 boundary。
4. high-water 之外的空预建孤儿可忽略；非空孤儿、缺失 tracked segment、generation identity 不匹配、boundary 内损坏或截短必须拒绝。
5. 只读 Open 不得截断 WAL、删除孤儿或改写 MANIFEST；它必须执行相同的缺失段/长度/记录完整性检查。

Legacy 边界：
- 旧 MANIFEST 没有 tag 7–9 时，不具有新式 generation 高水位和 durable boundary 证明；不得从目录扫描结果自动生成可信 cutoff。
- schema cutoff 以内的旧 generation 仍属 legacy/unverified；即使当前可见段连续，也不代表历史最高段未丢失。
- cutoff 之后的非空未跟踪新式 generation 是未提交数据，必须 fail-closed；空对象可视为未发布孤儿。
- 旧格式多段 WAL 的显式迁移仍未完成。普通 Open 不得静默升级或破坏性迁移；迁移必须保留原始目录副本，并证明旧数据 replay、SST 固化和 MANIFEST replay floor 的提交顺序。

## 5. DB Generation 切换与旧代际回收

当前 DB 生产轮转已接入 MANIFEST tracked generation：

1. 通过 DB 文件号分配器取得不冲突的新 generation identity。
2. 新 generation segment 0 文件 Sync、目录操作完成，并提交 MANIFEST kCreate。
3. 构造新 WAL；旧 WAL 必须 `StopAndSync()` 成功，任何 sticky error 都中止切换。
4. 在 DB 写路径/内存态提交区中衔接 WAL、MemTable、immutable 队列和 SuperVersion 的发布；失败时不得暴露半成品读视图。
5. Flush 将 SST AddFile、LastSequence、LogNumber/replay floor 和低于 floor 的 generation obsolete 状态按同一 MANIFEST edit 提交；只有提交成功后才允许回收旧 WAL。
6. 回收失败只能留下已由 MANIFEST 标记 obsolete 的文件，不得重新纳入 replay，也不得回滚已提交的 MANIFEST。

以上不等于所有提交点已完成 kill/reopen 验证；尤其要覆盖 MANIFEST commit uncertain、snapshot compaction、Checkpoint、只读 Open 和二次崩溃。

## 6. Reset 的事务语义与当前 API

Reset 不得对当前 generation 原地逐段删除。

- 当前无参数 `WAL::Reset()` 已 fail-closed 返回 InvalidArgument，不改变 WAL 文件或目录，也不清除 sticky error。
- DB 生产轮转使用独立新 generation，并非调用 `WAL::Reset()`。
- standalone transactional Reset 尚未实现。它必须接收由调用方/DB 文件号分配器保证唯一的新 generation identity，并提供独立权威提交锚点；缺少 MANIFEST 或等价外部 durable metadata sink 时，不得宣称具备 R-13 完整性保证。
- 事务化 Reset 必须先 drain active writers、CAS leader、buffered writes 与后台 Sync；final Sync 或元数据提交失败即 abort，旧 generation 保持完整。
- 新 generation segment 0 文件 Sync、目录持久化和权威元数据提交成功后，才允许切换活动 WAL；新 generation 发布后旧 generation 才可标记 obsolete 并延迟回收。
- 每个提交点都必须覆盖故障返回、进程立即退出、重开和二次崩溃；任意旧段删除失败不能影响新 generation 或已确认数据。

## 7. 故障注入矩阵

至少覆盖以下故障点，并对每个故障点分别执行“操作返回错误 / 进程立即退出 / 重新打开 / 再次退出并重开”的组合：

- segment 文件创建失败、文件 Sync 失败、目录 Sync 失败；
- 元数据临时文件创建、写入、Sync、Rename、Rename 后目录 Sync 失败；
- 元数据损坏、CRC 错误、generation 不匹配、版本不支持；
- 删除最高 segment、删除中间 segment、删除 segment 0；
- 高水位外空文件、非空文件、编号空洞；
- Reset 在新 generation 创建前、文件持久化后、元数据提交后、活动代际发布前后崩溃；
- MANIFEST replay floor 提交前后崩溃；
- 旧 generation 数据文件回收和元数据回收分别失败；
- Reset 与写入、预算刷盘、segment 预建、DB 析构并发；
- POSIX 与 Windows 的文件 Sync、原子替换和目录持久化能力差异。

每个恢复测试都必须验证全部已确认记录的 key/value/type/sequence，不只验证 Open 是否成功；恢复不确定、元数据不完整或无法证明持久化的情况不得判定为 PASS。

## 8. 外部技术实践核查

- RocksDB 的 `track_and_verify_wals_in_manifest` 将 WAL 的创建、关闭、obsolete 生命周期以及 log number、size、checksum 等信息纳入 MANIFEST，并在恢复时将 MANIFEST 中的预期 WAL 集合与磁盘文件对照。其文档明确指出，仅扫描当前 WAL 目录可能无法发现缺失或损坏的 WAL；对于尚未完成 Sync 的 WAL，也不能错误地把文件存在性或长度当成已持久化事实。参考：[RocksDB Track WAL in MANIFEST](https://github.com/facebook/rocksdb/wiki/Track-WAL-in-MANIFEST)。
- 因此，本协议后续实现不能只记录最高 segment 编号。还必须明确每个已确认持久化边界：至少记录已 Sync 的文件长度（必要时包括对应 sequence/checksum），并在恢复时拒绝将小于已确认长度的 WAL 当作可容忍尾部半写。否则“最高 segment 仍存在但文件尾部被截短”仍可能造成已确认数据丢失。
- SQLite WAL checkpoint 的顺序是先 Sync WAL，再把内容回写数据库，最后 Sync 数据库；只有完整 checkpoint 且没有旧读事务依赖 WAL 后，才允许 reset/reuse WAL。参考：[SQLite Write-Ahead Logging](https://www.sqlite.org/wal.html)。本项目的对应约束是：旧 WAL 只有在 SST 已持久化、MANIFEST replay floor 已持久化推进后才能回收；Reset 必须先发布独立的新 generation，不能先破坏旧日志。

特别注意：RocksDB 文档也指出，升级前已经存在、但从未被 MANIFEST 跟踪的旧 WAL 不会因启用跟踪选项而自动获得历史完整性证明。因此本项目不得在 Open 时仅根据当前目录扫描结果自动补写可信高水位或已 Sync 长度。Windows 的现有 `RenameFile` 使用 `MOVEFILE_WRITE_THROUGH`，而 `SyncDir` 对 NTFS 不支持目录 FlushFileBuffers 的特定错误按平台能力返回 OK；因此不能把“调用 SyncDir 返回 OK”单独视为跨平台等价的目录 fsync 证明。新 segment 必须采用“临时文件 Sync + 原子 Rename（Windows write-through）+ 平台目录持久化能力检查”的发布方式，并在验收报告中分别陈述 POSIX 与 Windows 的持久性保证边界。

## 9. 实施验收门槛

- 新式 generation 的最高 segment 被删除时，Open 必须 fail-closed。
- Reset 的任意删除故障不得使此前已确认记录不可恢复。
- 每个状态转移都有可重复的故障注入测试和对应恢复断言。
- WAL v2 记录格式逐字节守护保持通过。
- Linux GCC、Linux TSan、Windows MSVC 全量清理后重建并通过相关回归。
- 审查台账逐项记录代码、测试、运行结果和未关闭限制；未完成或无法证明的项目不得标记为已修复。


## 10. 已批准的 MANIFEST WAL 元数据扩展（2026-12-15）

用户已明确批准扩展 VersionEdit/MANIFEST，新增 WAL generation 与 durable-boundary 元数据，以及 WAL→VersionSet 的受控提交边界。实现必须以 MANIFEST 为 DB 模式的权威锚点；不得退回 sidecar-only 设计。

### 10.1 当前编码草案（已进入代码，尚未形成完整 DB 协议）

MANIFEST v2 外层长度/CRC/版本封装保持不变，VersionEdit 新增：

| Tag | 载荷 | 语义 |
|---:|---|---|
| 7 | `u64 generation + u8 action + u32 segment` | generation 生命周期与 segment 高水位事件 |
| 8 | `u64 generation + u32 segment + u64 durable_size + u64 last_sequence` | 某 segment 最后一次强同步确认的文件长度与末序号 |
| 9 | `u32 schema_version + u64 legacy_max_generation` | schema v2 显式声明仍属 legacy/untracked 的最大 WAL generation；v1 兼容读取并按 cutoff=0 解释 |

Tag 7 action：
- `kCreate=1`：新 generation 的 segment 0 已完成文件 Sync 和目录项持久化；只有对应 MANIFEST 提交成功后才可发布给写路径。
- `kPublishSegment=2`：发布下一个连续 segment，禁止跳号。
- `kObsolete=3`：仅在 replay floor 已推进到更大 generation 后标记旧 generation obsolete。
- `kSnapshot=4`：仅供 MANIFEST 全量快照使用，一次性恢复 generation 的最高 segment；增量提交不得使用。

Tag 8 只接受已发布 segment 的正 durable_size；长度和末序号必须单调推进。恢复必须校验 boundary 位于完整 WAL record 边界，且 boundary 内每条记录完整、CRC 正确。Tag 9 当前写入 schema v2；读取兼容早期 schema v1（cutoff=0）。版本未知或重复必须拒绝。cutoff 在首次启用后不可改变，所有 tracked generation 必须严格大于 cutoff。

### 10.2 已实现范围

以下代码已提交到指定分支：
- `434a4356d9d18caecf71f65c908235f53d2dc1e6`：VersionEdit tag 7/8 编码、解码及初始独立测试。
- `7348aeef2c8e7eff81dfe6ab2bdfae7893837fd1`：修正零 generation 测试夹具，确保真实清零字节。
- `c2db3a6fb3405d6db8f4f1d910b2236118e0b687`：增加 tag 9 schema marker 和 snapshot action。
- `90a52189debfe1fb0d0ad93b0803341b01a45bb1`：修正 schema 版本测试夹具的零字节常量。
- `e89eb317300fb22c22f7cfbafb0cfd32d6447785`：同步 MANIFEST tag 注释。
- `3a739cdc723ad237039b0a6b6d33ab6b4ca4e4e3`：VersionSet WAL generation 状态机、增量事件验证、Recover 回放、全量快照重写及状态查询 API；增加 case34。
- `a63f99e030cfe9fda4f4bceb7a37267358928dba`：补充 obsolete generation 在快照前保留、快照后剔除的专项断言。
- `950ae8508cef14417621e555843d3f29e0b72ac9`：DB Open 首轮 MANIFEST 高水位与 durable_size 磁盘核验；新增缺失最高段测试（case35）。
- `f250c2a4e2b24c70ee0eee379448aecfd9b70dfc`：修复 case34 测试变量作用域。
- `1eff13cf5853fc5f9375b978956ee4cee26c6496`：Recover parser 引入 durable boundary；DB 重放透传 MANIFEST boundary；新增 WAL case35。
- `7b99c833bead6ebb19298837393bac8ad03cbb23`：修正 boundary 后完整未确认记录仍可解析的边界条件。
- `a31f590aa9f2a5aa05577af2345f1428bd06f532`：tag9 扩展为 schema v2，显式持久化 legacy_max_generation。
- `61b2c2972ea8d097a8f642eb63fab9752765fd98`：增加 schema v1 兼容读取与 cutoff 往返/拒绝测试。
- `98a9ee098fdf4b91f4909e7ccc6c799755ed8900`：UpdateNextFileNumber 纳入 WAL orphan generation，防止复用孤儿文件号；新增 case36。
- `7fbcade53dd7d5b4e774a683d8c86abe2f9e4d3f`：为 durable-boundary 测试失败增加临时诊断（后续已移除）。
- `00ba58381a839da884a2b8e35252cd5741d0b29d`：移除 case34 临时诊断输出。
- `e2871598b92980824e608c164336fd72b9932307`：修正缺失高水位测试夹具，显式包含 tracking marker。
- `62880a76301c8fa02216fb1d782c45f98ee7dbbd`：新增 case37，验证 legacy cutoff 之后的非空未跟踪 WAL 必须拒绝。
- `f2d780e1522c9eeb2e3faef821eda9e558dbfb93`：限制 case37 文件号分配重试次数，避免测试夹具在分配失败时无限循环。

VersionSet 状态机目前验证 generation 身份和文件号预留范围、generation 单调创建、segment 连续发布、replay floor 推进后 obsolete、durable boundary 单调推进、boundary sequence 域及快照重建。运行期状态先在私有候选 map 中完整构建，MANIFEST Append+Sync 成功后再 move 发布，避免持久化后再分配。

### 10.3 尚未实现，不能宣称 R-13/R-15 已关闭

1. DB Open 已开始消费 MANIFEST WAL 集合：要求活动 tracked generation 的 0..high-water 段全部存在；实际文件长度不得小于 durable_size；高水位之外的空预建孤儿可忽略，非空未跟踪新式 generation（高于显式 legacy cutoff）拒绝打开。该验证尚未覆盖所有平台持久性语义和 sidecar 删除故障注入。
2. WAL 尚未提供 segment-published / durable-boundary 回调；segment 创建、后台预建、sealed segment sync、显式 sync、预算后台 sync 仍未全部提交 MANIFEST。
3. `WAL::Recover` 已接收 durable_size/last_sequence：要求文件长度不小于 durable_size、boundary 落在完整 record 边界、boundary 内损坏拒绝；boundary 外完整记录仍可恢复，尾部残缺继续按既有 recovery mode 处理。尚需将该边界与真实 WAL Sync 的 MANIFEST 提交回调接通。
4. DB 新库创建与 legacy 数据库升级尚未迁移到受 MANIFEST 跟踪的新 generation；tag9 v2 的 cutoff 由迁移过程显式确定，legacy WAL 必须保留到 replay floor 持久化推进。
5. Flush/Compaction 的 MANIFEST edit 尚未同时推进 replay floor 并标记对应 tracked generation obsolete；Checkpoint 与只读 Open 的 tracked WAL 语义仍需专项验证。
6. R-15 的 transactional Reset 尚未实现；不得在当前 generation 原地删除段文件。

### 10.4 兼容性边界

新代码继续读取旧 MANIFEST tag 1–6；旧数据库没有 tag 7–9 时保持 legacy/unverified，不得通过目录扫描补造历史高水位。第一次提交 WAL tracking 元数据后，旧版本因不认识 tag 7–9 将无法读取该 MANIFEST；因此新格式提交后不承诺向旧二进制降级打开。该约束必须在版本兼容矩阵和发布说明中明确。

### 10.5 当前验证状态

- GitHub Actions 对初始 tag7/8 提交 `434a4356` 的 run `49474155436` 中，Linux GCC 全量构建成功，但 `manifest_recovery` 因测试夹具未真正清零 generation 字节而失败；Linux TSan job 成功。该失败保留，不删除、不弱化断言。
- 测试夹具修正及 tag9/VersionSet 状态机提交对应的后续 Actions runs 在本次台账更新时仍未全部完成；必须以各自精确 HEAD 的最终 job 结果更新，不得用旧 run 替代。
- 当前无法从本地容器访问 GitHub 网络，未运行本地全量清理构建。CI 是本轮唯一构建/测试证据来源。


### 10.6 DB 侧核验与 legacy cutoff（阶段性实现）

tag9 schema v2 在 schema version 后增加 `legacy_max_generation`。该 cutoff 必须由显式迁移过程确定，不能在每次 Open 时根据当前目录重算。cutoff 不可变；所有 tracked generation 编号必须严格大于 cutoff。恢复时：
- 未跟踪 generation `<= legacy_max_generation` 属于旧库遗留集合，只能按 legacy/unverified 语义重放；
- 未跟踪 generation `> legacy_max_generation` 是缺少 MANIFEST 提交记录的新式 WAL；空文件可视为未发布孤儿，非空文件必须 fail closed；
- 新式 generation 的所有已发布段 `0..highest_segment` 必须存在；文件长度不得小于 MANIFEST durable_size；
- 文件号分配器必须扫描 WAL 文件名，包括孤儿 WAL，防止重用 generation identity。

当前 DB Open 已实现上述磁盘集合核验的首版；WAL Sync/segment publish 尚未通过回调自动更新 MANIFEST，因此不能将当前实现理解为完整的运行期 R-13 协议。


## 10.7 当前代码接线状态更新（2026-12-15，覆盖 10.3 的早期阶段描述）

第 10.3 节记录的是回调接线前的状态。按当前分支 HEAD `ef4d1fd0d2f9eeb9540b500589ac9546a0c98d5b` 的代码复核，以下部分已进入生产代码：

1. **DB Open 核验**：读取 MANIFEST tracked-generation 状态，逐段检查已发布的 0..high-water 文件存在性和 durable_size 下限；将 MANIFEST durable_size/last_sequence 传入 WAL Recover。boundary 内要求完整记录、CRC、记录边界和末序号一致。
2. **WAL 事件回调**：segment 预建文件 Sync 与目录操作完成后提交 MANIFEST high-water；显式 Sync、后台 in-place Sync、sealed segment Sync 在 WAL 文件 Sync 后提交 durable byte size 与 last sequence。元数据提交失败进入 sticky error，不向强同步调用方报告成功。
3. **DB 代际轮转/回收**：新 tracked generation 创建和 MANIFEST 事件先于新写路径发布；旧 WAL StopAndSync 必须成功；Flush 在 MANIFEST edit 中推进 replay floor 并标记低于 floor 的 generation obsolete，随后执行旧代际回收。
4. **无参 Reset**：`WAL::Reset()` 当前 fail-closed 返回 InvalidArgument，避免缺少新 generation 身份与提交锚点时原地删除旧段。它不是 transactional Reset 的实现。

以上接线仍未达到第 9 节完整验收条件。未完成项继续包括：旧格式数据库显式迁移与 legacy replay 保留；metadata commit uncertain/崩溃重开矩阵；所有 active/background/budget/sealed Sync 交错；Checkpoint 与只读打开；MANIFEST snapshot/replay-floor/obsolete 二次崩溃；standalone transactional Reset API 及每个提交点 kill/reopen；Windows unsupported directory flush 的平台保证边界。

**CI 记录**：HEAD `ef4d1fd0d2f9eeb9540b500589ac9546a0c98d5b` 对应 run `49499062910`：Linux TSan success；Linux GCC 全量构建、Regressions、tune quick、soak profile smoke success，RocksDB A/B 尚在运行；Windows MSVC Release 全量构建、Regressions、tune quick success，soak 尚在运行。workflow 尚未整体结束，不记为最终全绿。本地 clean build 未执行。
