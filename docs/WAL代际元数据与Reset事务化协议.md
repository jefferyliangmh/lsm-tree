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

## 2. Generation 元数据

每个新式 WAL generation 使用独立元数据文件：

- WAL 数据：`WAL-<generation>.log`、`WAL-<generation>_<segment>.log`
- 持久化元数据：`WAL-<generation>.meta`
- 原子替换暂存文件：同目录唯一临时文件；临时文件不得被当作有效元数据。

元数据至少包含：

- 固定 magic 和元数据格式版本；
- generation 编号；
- 单调递增的 `highest_published_segment`；
- 元数据记录长度及 CRC32C；
- 保留字段必须写零，读取时拒绝未知不兼容版本或非零保留字段。

该高水位表示“该 generation 中，已经完成数据文件和目录项持久化、且允许 WAL 写者使用的最高 segment 编号”，不是目录扫描推测值，也不是单纯的最大文件名。元数据还必须记录每个已 Sync segment 的持久化长度（或等价的最后 Sync 边界）；恢复不得把小于已记录持久化长度的文件当作可容忍尾部半写。活动 segment 的 Sync 成功只有在对应持久化边界元数据也成功提交后，才能作为强持久化成功向调用方确认。

## 2.1 每段持久化边界日志（避免把长度表塞进代际元数据）

单个 generation 的高水位文件只负责证明“哪些 segment 名称已发布”，不应在每次写入 Sync 时重写一个随 segment 数量增长的整表。每个已发布 segment 另有一个固定格式的追加式边界日志：

- `WAL-<generation>_<segment>.sync`；segment 0 对应 `WAL-<generation>.sync`。
- 固定长度记录至少包含 magic、sidecar 格式版本、segment index、WAL durable length、CRC32C；保留字段必须为零。
- 初始化时必须先创建 sidecar 并写入、Sync 一条 durable length=0 的基准记录。sidecar 与 WAL segment 都完成文件 Sync 和目录持久化后，才允许 generation 高水位覆盖该 segment。
- 每次 WAL 文件 Sync 成功后，才向对应 sidecar 追加一条新的 durable length 记录并 Sync sidecar。只有 sidecar Sync 成功，调用方才可把这次 WAL Sync 视为完整的强持久化确认。
- 边界长度必须单调不减，且不得超过 WAL 文件的逻辑长度。sidecar 更新必须串行化；如果并发 Sync 结果乱序到达，较小边界不得覆盖较大边界。
- sidecar 末尾不足一个完整记录的字节，只能作为最后一次未完成追加的残留忽略；完整长度记录 CRC 错误、字段非法、index 不匹配、长度回退或越过 WAL 文件长度都必须 fail-closed。基准记录缺失或损坏不得忽略。
- 恢复必须确保 WAL 解析游标至少完整走到最后一个已确认 durable length；在 durable length 之前遇到半条记录、CRC 错误或非法记录必须拒绝打开。durable length 之后的字节属于未确认窗口，可按现有尾部策略处理；不能把该窗口中的半写当作已确认数据。
- WAL 记录 v2 字节格式不变；`.sync` 是独立 sidecar 格式，必须有独立的字节级守护和故障注入。

这一设计使高水位更新只发生在 segment 预建批次发布时，而每次 Sync 只追加一个固定长度边界记录，避免 O(segment_count) 元数据重写。

## 2.2 独立锚定约束：sidecar 不能成为唯一事实来源（本轮新增的阻断项）

上一版协议存在一个完整性缺口：如果 .meta 或 .sync 本身被删除/回退，而恢复只根据当前目录判断是否属于 legacy，那么恢复仍可能把“元数据丢失”误判为“旧格式从未有元数据”。给 sidecar 加 CRC 只能检测内容损坏，不能检测整个 sidecar 消失；在同一目录中增加第二个 sidecar 也不能形成独立证明。

因此，**独立 sidecar 不能作为 DB 模式下最高 segment 和已确认 Sync 边界的唯一权威记录**。数据库必须有一个独立于 WAL generation 文件的提交锚点。首选锚点是 MANIFEST：

1. MANIFEST 必须记录每个仍在 replay 范围内的 WAL generation 的身份、创建/obsolete 生命周期和最高已发布 segment；segment 文件与目录项完成持久化后，先提交对应 MANIFEST 记录，之后才允许发布给写路径。
2. 每个必须提供强持久性保证的 WAL Sync，顺序为：WAL 数据文件 Sync → MANIFEST 追加并 Sync 对应 generation/segment/durable length（必要时含最后 sequence/checksum）→ 才向显式强同步调用方返回成功。MANIFEST 提交失败必须让 WAL/DB 进入 sticky fail-closed 状态。
3. 恢复以 MANIFEST 中的 WAL 集合和高水位为准，对照磁盘检查缺失 generation、缺失最高/中间 segment、文件长度小于最后已确认 durable length。不得通过扫描现存文件重建缺失的 MANIFEST 事实。
4. .meta / .sync 可作为本地缓存、诊断副本或降低恢复成本的校验材料，但不能取代 MANIFEST 的权威记录。若 sidecar 与 MANIFEST 不一致，拒绝打开。
5. 只有 MANIFEST replay floor 已推进且 generation 被标记 obsolete 后，才可回收其 WAL 和 sidecar；回收失败仅允许留下可识别的 obsolete 文件。

该方案意味着需要扩展 VersionEdit/MANIFEST（例如新增 WAL generation 与 durable boundary 记录 tag），并让 WAL 在 segment 发布/强 Sync 时通过受控回调提交 VersionSet 元数据。必须先完成锁序、提交状态不确定、MANIFEST snapshot 重写、只读打开、Checkpoint 和旧格式迁移的设计，不能把回调直接放进现有 io_mu_ 临界区。

**Standalone WAL 的限制也必须显式定义**：不受 DB VersionSet/MANIFEST 管理的独立 WAL，不能声称具有 DB 级“最高 segment 丢失可检测”证明。要么为 standalone WAL 提供调用方持有的独立 durable metadata sink/anchor，要么将它限定为 legacy/unverified 模式并拒绝在缺少锚点时承诺强完整性。不得悄悄复用一个可被一起删除的 sidecar 来宣称已解决 R-13。

此项是实现前置条件。由于它涉及 MANIFEST 磁盘格式扩展和 WAL/VersionSet API/回调边界，按仓库事务规则属于重大变更；在获得明确批准前，只做审计、协议完善和不依赖该格式变更的工作，不提交生产实现。
## 3. Segment 发布顺序

发布一个或一批新 segment 时必须遵循以下顺序：

1. 在 generation 的准备锁下确定连续的待发布编号，并预留所有内存容器容量。
2. 在同一目录创建唯一临时文件（不直接暴露最终 segment 文件名），对临时文件执行文件 Sync，确保空文件实体和长度持久化。
3. 将临时文件原子 Rename 到最终 segment 名称；POSIX 随后 SyncDir，Windows 依赖 RenameFile 的 MOVEFILE_WRITE_THROUGH 并仍检查 SyncDir 返回值。不得把 Windows 对目录 FlushFileBuffers 不支持的 best-effort OK 误写成与 POSIX fsync(dirfd) 等价；平台能力矩阵必须明确记录该差异。
4. 通过同目录临时文件写入新元数据；Sync 临时文件；原子 Rename 替换正式 `.meta`；再次执行平台要求的目录持久化操作。
5. 重新以追加方式打开最终 segment 文件，检查其长度仍为 0；只有以上步骤全部成功，才允许将新 segment 句柄发布到 `next_` / `segment_pool_`，从而允许写路径使用它们。

任一步骤失败都不得发布新 segment。失败遗留的未发布文件只能是空文件；清理失败时可留作孤儿，但恢复必须根据元数据将其识别为未发布对象，不得重放其内容。若发现高水位之外的 segment 非空，恢复必须 fail-closed。

元数据高水位只增不减。segment 轮转使用已发布的预建 segment，不需要再次推进高水位。

## 4. 恢复校验

对 MANIFEST replay floor 及以上的每个带元数据 generation：

1. 元数据必须存在、可完整读取、CRC 正确，generation 必须与文件名一致。
2. segment 0 至 `highest_published_segment` 必须全部存在，编号连续；任何一个缺失（包括最高段）都拒绝打开。
3. 高水位之外的遗留文件只有在可证明为空时才可作为未发布孤儿处理；非空即损坏，拒绝打开。
4. 只读打开不得修改文件或元数据；它执行同样的完整性校验，但不清理孤儿。
5. 高水位元数据缺失或损坏不得通过“扫描现存 WAL 后重建高水位”自动修复，因为这会把已丢失的最高段误判为从未存在。

旧格式兼容策略：

- 只有 segment 0、没有编号后续 segment 的旧 generation 可以按 legacy 单段方式读取；它不具备新式高水位证明，诊断结果必须标记为 legacy/unverified。
- 发现编号后续 segment、但没有有效元数据的旧 generation，必须拒绝自动升级为已验证状态。目录扫描只能证明当前文件连续，不能证明历史最高段没有丢失。
- 旧式多段 WAL 的迁移必须是显式流程：先在用户可保留原始目录副本的前提下验证现有段、恢复并固化数据，再创建带元数据的新 generation；不能在普通 Open 中悄悄补写高水位。

## 5. Generation 切换与旧代际回收

DB 生产轮转必须保证：

1. 新 generation 的 segment 0、初始元数据及目录项均完成持久化后，才可进入 DB 内存状态提交区。
2. WAL、MemTable、immutable 队列和 SuperVersion 的发布仍作为一个受锁保护的提交步骤；提交失败时旧 generation 保持可恢复，新 generation 只能留下空的、未引用的 generation。
3. MANIFEST replay floor 推进前，旧 generation 的数据和元数据均不得删除。
4. MANIFEST replay floor 已持久化推进后，旧 generation 的数据文件和元数据才可回收；回收中断留下的旧文件必须被识别为 obsolete，不得重新纳入 replay。
5. 元数据回收失败不能回滚已提交的 MANIFEST，也不能删除仍被 replay floor 引用的 generation。

## 6. Reset 的事务语义

Reset 不再对当前 generation 做“先删旧段、再创建空段”的原地操作。

事务化 Reset 必须创建一个全新的、唯一 generation：

1. 关闭当前 WAL 的写入准入，等待所有已准入写者、leader、缓冲写入和后台 Sync 完成；任何最终 Sync 错误都中止 Reset。
2. 新 generation 的 segment 0 和初始元数据按第 3 节顺序持久化。
3. 只有新 generation 完整可恢复后，才发布新的活动 WAL 路径/代际。
4. 新 generation 发布前失败：旧 generation 保持完整、可恢复；新文件可作为未引用孤儿。
5. 新 generation 发布后，旧 generation 进入 obsolete 状态，延迟回收；删除任何旧文件失败都不能使新 generation 失效。
6. Reset 的调用方必须提供由 DB 文件编号分配器保证唯一的 generation 标识；独立 WAL 使用者也必须提供不冲突的目标路径。禁止在 WAL 类内部猜测一个可能与 SST/MANIFEST 文件编号冲突的 generation。

若现有无参数 `Reset()` 无法获得唯一的新 generation 标识，则必须调整其接口或将其变为显式失败的兼容入口；不得继续执行不安全的原地删除算法。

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
