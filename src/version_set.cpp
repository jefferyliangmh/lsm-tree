// ============================================================================
// 文件: src/version_set.cpp
// 模块: 版本（Version）与版本集合（VersionSet / MANIFEST）实现
// 职责: Version 维护各层 SST 元数据布局（排序、disjoint 判定、索引缓存）；
//   VersionSet 通过 MANIFEST 持久化版本变更（VersionEdit），启动时回放
//   恢复，并管理全局文件号分配与 MANIFEST 截断。
//
// 设计要点:
//   - Version 发布后不可变：LogAndApplyLocked 拷贝 current_ 应用 edit 后
//     整体替换发布，读者持 shared_ptr 无锁共享（配合 SuperVersion）。
//   - RefreshLevelLayout（AddFile/RemoveFile 及批量登记收尾调用）按真实 key 区间
//     判定各层是否两两不相交（level_disjoint），并同步重建 by-number
//     降序索引 order_by_number_（5.2），供重叠层点查新→旧顺序遍历。
//   - Overlapping 返回 vector<const FileMeta*>（4.4 指针化），避免按值
//     拷贝字符串键与 shared_ptr<TableReader>；user key 比较直接走 Slice。
//   - MANIFEST v2 记录格式（磁盘格式，禁止改动，test_p1 逐字节守护）：
//     [u32 长度|0x80000000][u32 crc32c][1B 版本=2][VersionEdit 载荷]。
//     提交顺序不可乱：先 Append+Sync 日志成功，再更新内存 current_。
//   - MANIFEST 只追加，记录数/字节数达阈值后重写全量快照，CURRENT 经
//     tmp+Sync+Rename+SyncDir 原子切换；文件号批量预留摊薄元数据写。
//   - Recover 在 map 上折叠 AddFile/DeleteFile 得最终文件集，OpenBatch
//     并行打开 SST；缺失引用报 Corruption，孤儿 SST 与孤儿 MANIFEST 清理
//     （MF-D1：CURRENT 未指向的严格编号 MANIFEST 一并回收）。
// 性能相关: 读路径取 Current() 指针后全程无锁；点查依赖 disjoint 标志
//   与降序索引缓存避免每次排序；元数据 I/O 通过预留与截断摊薄。
// 注意事项: MANIFEST 写失败即置 commit_state_uncertain_（单向标志），
//   此后拒绝一切提交，必须重开库；快照必须含全部 AddFile。
// ============================================================================
#include "lsm/version_set.h"
#include "lsm/env.h"
#include "lsm/crc32c.h"
#include "lsm/metrics.h"
#include "lsm/sequence_number.h"

#include <algorithm>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <limits>
#include <set>
#include <map>
#include <new>
#include <stdexcept>
#include <unordered_map>

namespace lsm {

    namespace {
        // MANIFEST v2 格式常量（磁盘格式，禁止改动，test_p1 逐字节守护）：
        // 长度头最高位=1 标记 v2 记录（带 CRC 与版本字节）；低 31 位为载荷长度。
        // 旧 v1 记录长度头无标志位、无 CRC，Recover 兼容读取（只读不写）。
        constexpr uint32_t kManifestV2Flag = 0x80000000u;
        constexpr uint8_t kManifestRecordVersion = 2;

        // 功能: 把 VersionEdit 编码成一条完整 MANIFEST v2 记录：
        //       [u32 长度|v2 标志][u32 crc32c][1B 版本][edit 载荷]。
        // 原理: CRC 覆盖「版本字节+载荷」，回放时先验 CRC 再解码，
        //   半写/位翻转记录在解码前就被拦截（磁盘格式，禁止改动）。
        // 参数: edit 待提交变更；record 输出完整记录字节。
        // 返回: OK 或 InvalidArgument（载荷 ≥2GiB 无法用低 31 位表达）。
        // 线程安全: 纯函数；调用方（AppendEditLocked）持 mu_。
        Status EncodeManifestRecord(const VersionEdit& edit, std::string* record) {
            std::string payload(1, static_cast<char>(kManifestRecordVersion));
            payload.append(edit.Encode());
            // 分支: 长度必须放得进低 31 位（最高位被 v2 标志占用）。
            if (payload.size() >= kManifestV2Flag)
                return Status::InvalidArgument("MANIFEST record is too large");

            uint32_t length = static_cast<uint32_t>(payload.size()) | kManifestV2Flag;
            uint32_t crc = CRC32C::Compute(payload.data(), payload.size());
            record->assign(reinterpret_cast<const char*>(&length), sizeof(length));
            record->append(reinterpret_cast<const char*>(&crc), sizeof(crc));
            record->append(payload);
            return Status::OK();
        }

        // 功能: 解码一条 MANIFEST 记录载荷（长度/CRC 头已由调用方剥离并校验）。
        // 参数: versioned=true 表示 v2 记录（载荷首字节为版本号，需剥掉）；
        //       false 为旧 v1 记录（直接是 edit 载荷，兼容读取历史库）。
        // 返回: false=空记录/版本号不符/edit 解码失败。
        // 线程安全: 调用方持 mu_（Recover 内）。
        bool DecodeManifestRecord(const char* data, size_t size,
            bool versioned, VersionEdit* edit) {
            if (size == 0 || (versioned && size == 1)) return false;
            // 分支: v2 记录先核对版本字节，再跳过它解码 edit。
            if (versioned) {
                if (static_cast<uint8_t>(data[0]) != kManifestRecordVersion)
                    return false;
                return edit->Decode(data + 1, size - 1);
            }
            // 分支: 旧 v1 记录无版本字节，直接解码（只读兼容路径）。
            return edit->Decode(data, size);
        }

        // 把一条 VersionEdit 中的 WAL 元数据事件应用到候选状态。
        // runtime 提交与 Recover 共用同一状态机，避免内存提交和重放语义分叉。
        Status ApplyWalMetadataEdits(const VersionEdit& edit,
            VersionSet::WalGenerationMap* generations, bool* tracking_enabled,
            uint64_t* legacy_max_generation, uint64_t log_number,
            uint64_t next_file_number,
            bool recovery, bool allow_snapshot) {
            const auto fail = [recovery](const char* message) {
                return recovery ? Status::Corruption(message)
                                : Status::InvalidArgument(message);
            };
            if (edit.HasWalTrackingMarker()) {
                if (*tracking_enabled &&
                    edit.WalLegacyMaxGeneration() != *legacy_max_generation)
                    return fail("MANIFEST WAL legacy cutoff changed after tracking was enabled");
                if (!*tracking_enabled) {
                    *legacy_max_generation = edit.WalLegacyMaxGeneration();
                    *tracking_enabled = true;
                }
            }
            if ((!edit.WalGenerationEdits().empty() ||
                !edit.WalDurableBoundaries().empty()) && !*tracking_enabled)
                return fail("MANIFEST WAL metadata appears without tracking schema marker");

            for (const auto& event : edit.WalGenerationEdits()) {
                // 第一条 MANIFEST 记录是基线镜像，而非状态转换。
                // 空数据库在该记录中可以没有 generation 事件；
                // 一旦启用 WAL 跟踪，其中的 generation 事件必须全部是
                // 由 WriteSnapshotLocked 输出的 kSnapshot 条目。
                if (allow_snapshot &&
                    event.action != VersionEdit::WalGenerationAction::kSnapshot)
                    return fail("initial MANIFEST record contains a WAL transition instead of a snapshot");
                if (event.generation == 0 ||
                    event.generation <= *legacy_max_generation ||
                    event.generation >= next_file_number)
                    return fail("MANIFEST WAL generation is outside the reserved file-number range");
                auto it = generations->find(event.generation);
                switch (event.action) {
                case VersionEdit::WalGenerationAction::kCreate: {
                    if (event.segment != 0 || event.generation < log_number ||
                        it != generations->end() ||
                        (!generations->empty() &&
                            event.generation <= generations->rbegin()->first))
                        return fail("MANIFEST WAL generation creation is duplicate, below replay floor, or regressed");
                    generations->emplace(event.generation,
                        VersionSet::WalGenerationState{});
                    break;
                }
                case VersionEdit::WalGenerationAction::kPublishSegment: {
                    if (it == generations->end() || it->second.obsolete ||
                        it->second.highest_segment == (std::numeric_limits<uint32_t>::max)() ||
                        event.segment != it->second.highest_segment + 1)
                        return fail("MANIFEST WAL segment publication is not contiguous");
                    it->second.highest_segment = event.segment;
                    break;
                }
                case VersionEdit::WalGenerationAction::kObsolete: {
                    if (event.segment != 0 || it == generations->end() ||
                        it->second.obsolete || event.generation >= log_number)
                        return fail("MANIFEST WAL generation became obsolete before replay floor advanced");
                    it->second.obsolete = true;
                    break;
                }
                case VersionEdit::WalGenerationAction::kSnapshot: {
                    if (!recovery || !allow_snapshot || event.generation < log_number ||
                        it != generations->end() ||
                        (!generations->empty() &&
                            event.generation <= generations->rbegin()->first))
                        return fail("MANIFEST WAL generation snapshot is invalid in this context or below replay floor");
                    VersionSet::WalGenerationState state;
                    state.highest_segment = event.segment;
                    generations->emplace(event.generation, std::move(state));
                    break;
                }
                default:
                    return fail("MANIFEST WAL generation action is unknown");
                }
            }

            // LogNumber 是整个结果状态的重放下界，
            // 而不仅是 kObsolete 事件的约束。若把它推进到仍活跃的
            // generation 之上，就会留下不可能成立的 MANIFEST 状态，
            // 而这种状态原本只有打开数据库时的交叉校验才能发现。
            for (const auto& [generation, state] : *generations) {
                if (!state.obsolete && generation < log_number)
                    return fail("MANIFEST retains an active WAL generation below replay floor");
            }

            for (const auto& boundary : edit.WalDurableBoundaries()) {
                if (boundary.generation == 0 || boundary.last_sequence == 0 ||
                    boundary.last_sequence > kMaxAssignableSequenceNumber)
                    return fail("MANIFEST WAL durable boundary has an invalid identity or sequence");
                auto generation = generations->find(boundary.generation);
                if (generation == generations->end() || generation->second.obsolete ||
                    boundary.segment > generation->second.highest_segment ||
                    boundary.durable_size == 0)
                    return fail("MANIFEST WAL durable boundary references an unpublished segment");
                auto& segment = generation->second.durable_segments[boundary.segment];
                if (segment.has_durable_boundary) {
                    // 重放或重试完全相同的稳定前缀是幂等的。
                    // 仅单侧推进或任何回退仍然非法：字节边界和
                    // 序列号边界必须描述同一个完整记录前缀。
                    if (boundary.durable_size == segment.durable_size &&
                        boundary.last_sequence == segment.last_sequence)
                        continue;
                    if (boundary.durable_size <= segment.durable_size ||
                        boundary.last_sequence <= segment.last_sequence)
                        return fail("MANIFEST WAL durable size/sequence boundary did not advance together");
                }
                segment.has_durable_boundary = true;
                segment.durable_size = boundary.durable_size;
                segment.last_sequence = boundary.last_sequence;
            }

            // WAL 序列号在所有 segment 和 generation 之间全局有序。
            // 不同已封存 segment 的 Sync 回调可能乱序提交，
            // 因此要校验最终的有序状态，而不是 MANIFEST 事件顺序。
            // 每条已记录的非空持久化前缀都必须随其
            // (generation, segment) 标识的递增而严格推进；否则恢复时可能
            // 重放较晚的 WAL 文件，并悄悄把序列号前沿向后移动。
            uint64_t previous_durable_sequence = 0;
            for (const auto& [generation_number, generation_state] : *generations) {
                (void)generation_number;
                for (const auto& [segment_number, segment_state] : generation_state.durable_segments) {
                    (void)segment_number;
                    if (!segment_state.has_durable_boundary) continue;
                    if (segment_state.last_sequence <= previous_durable_sequence)
                        return fail("MANIFEST WAL durable sequence regresses across segment/generation order");
                    previous_durable_sequence = segment_state.last_sequence;
                }
            }

            return Status::OK();
        }
    }

    // 功能: 判断文件名是不是规范 WAL 段或 legacy wal.log。
    // 原理: 与 db.cpp 匿名命名空间的 ParseWalName 同一规则（无前导零；
    //       拒绝 WAL-01.log、WAL-1_01.log，段号 0 只写成 WAL-<代际>.log）。
    //       无 CURRENT 时，只有「规范名且长度 > 0」的 WAL 才是已确认数据的
    //       唯一副本，不能先落一份空 MANIFEST。空的规范 WAL 是编号夹具或
    //       占位文件，仍应初始化快照。畸形 WAL-*.log 不在这里拦截：先落
    //       快照，再由 DB 构造期抛出 "malformed WAL segment filename"，
    //       与收紧本门闩之前的行为一致。两处解析必须保持一致。
    static bool IsCanonicalWalName(const std::string& name) {
        if (name == "wal.log") return true;
        constexpr const char* prefix = "WAL-";
        constexpr const char* suffix = ".log";
        constexpr size_t prefix_size = 4;
        constexpr size_t suffix_size = 4;
        if (name.size() <= prefix_size + suffix_size ||
            name.compare(0, prefix_size, prefix) != 0 ||
            name.compare(name.size() - suffix_size, suffix_size, suffix) != 0)
            return false;
        const char* begin = name.data() + prefix_size;
        const char* end = name.data() + name.size() - suffix_size;
        uint64_t generation = 0;
        const auto parsed = std::from_chars(begin, end, generation);
        if (parsed.ec != std::errc{} || parsed.ptr == begin ||
            std::to_string(generation) != std::string(begin, parsed.ptr))
            return false;
        if (parsed.ptr == end) return true;
        if (*parsed.ptr != '_') return false;
        const char* segment_begin = parsed.ptr + 1;
        uint32_t segment = 0;
        const auto segment_parsed = std::from_chars(segment_begin, end, segment);
        return segment_parsed.ec == std::errc{} && segment_parsed.ptr == end &&
            segment != 0 &&
            std::to_string(segment) == std::string(segment_begin, end);
    }

    // 功能: 解析「前缀+纯数字+后缀」形态的文件名，取出文件号
    //       （如 "123.sst"→123、"MANIFEST-7"→7）。
    // 参数: name 文件名（不含目录）；prefix/suffix 期望的前后缀；
    //       number 输出解析出的文件号。
    // 返回: true 解析成功；false=前后缀不符/中间非纯数字/空数字段。
    // 原理: from_chars 要求消费到末尾（ptr==end），拒绝 "12abc.sst" 之类
    //   混入非数字的名字，避免把无关文件误当编号文件。
    // 线程安全: 纯函数。
    static bool ParseNumberedFile(const std::string& name,
        const std::string& prefix, const std::string& suffix, uint64_t* number) {
        // 分支: 长度不足或前后缀不匹配 → 非目标形态文件。
        if (name.size() <= prefix.size() + suffix.size() ||
            name.compare(0, prefix.size(), prefix) != 0 ||
            name.compare(name.size() - suffix.size(), suffix.size(), suffix) != 0)
            return false;

        const char* begin = name.data() + prefix.size();
        const char* end = name.data() + name.size() - suffix.size();
        auto parsed = std::from_chars(begin, end, *number);
        return parsed.ec == std::errc{} && parsed.ptr == end;
    }

    // 功能: 扫描目录中的编号文件（*.sst 与 MANIFEST-*），把待分配文件号
    //       推进到「已见最大号+1」与现值的较大者。
    // 原理: MANIFEST 记录的预留上界可能落后于磁盘实际（崩溃在预留提交
    //   与文件创建之间），按目录最大号兜底可防止重发已用文件号导致覆盖。
    // 参数: children 目录文件名列表；next_file_number 就地推进的号游标。
    // 返回: OK 或 Corruption（号空间耗尽，无法再 +1）。
    // 线程安全: 调用方持 mu_（Recover 内）。
    static Status UpdateNextFileNumber(const std::vector<std::string>& children,
        uint64_t* next_file_number) {
        uint64_t highest = 0;  // 目录中已见的最大文件号
        // 循环: SST、MANIFEST 与 WAL generation 共用全局文件号空间。
        // WAL 孤儿也必须推进号游标，避免失败创建留下的 WAL 文件被后续
        // generation 重用并覆盖。段号只影响文件身份，不影响 generation 高水位。
        for (const auto& name : children) {
            uint64_t number = 0;
            if (ParseNumberedFile(name, "", ".sst", &number) ||
                ParseNumberedFile(name, "MANIFEST-", "", &number)) {
                highest = std::max(highest, number);
                continue;
            }
            if (name.rfind("WAL-", 0) == 0 &&
                name.size() > 8 &&
                name.compare(name.size() - 4, 4, ".log") == 0) {
                const std::string body = name.substr(4, name.size() - 8);
                const size_t separator = body.find('_');
                const std::string generation_text =
                    body.substr(0, separator);
                const auto parsed = std::from_chars(
                    generation_text.data(),
                    generation_text.data() + generation_text.size(), number);
                if (generation_text.empty() || parsed.ec != std::errc{} ||
                    parsed.ptr != generation_text.data() + generation_text.size() ||
                    number == 0)
                    return Status::Corruption(
                        "malformed WAL generation filename while allocating file numbers");
                highest = std::max(highest, number);
            }
        }
        // 分支: 最大号已是 uint64 上限 → 无法再分配，报损坏。
        if (highest == (std::numeric_limits<uint64_t>::max)())
            return Status::Corruption("file number space exhausted");
        *next_file_number = std::max(*next_file_number, highest + 1);
        return Status::OK();
    }

    // ============================================================================
    // Version
    // ============================================================================

    // 功能: 向指定层登记一张 SST（必要时扩容 levels），重排该层顺序并
    //       RefreshLevelLayout（同步重建 disjoint 标志与降序索引缓存）。
    // 原理: L0 按文件号降序（新→旧）——L0 文件 key 区间重叠，点查必须
    //   最新优先线性扫；Ln 按 smallest_ikey 升序——不相交层据此二分定位
    //   唯一候选文件。排序放在写侧一次完成，读侧零排序开销。
    // 参数: level 目标层号；f MANIFEST 元数据；reader 已打开读取器（move 持有）。
    // 线程安全: 仅构建期由持 VersionSet::mu_ 的提交线程调用；发布后不可变。
    void Version::AddFile(int level, const VersionEdit::FileMeta& f,
        std::shared_ptr<TableReader> reader) {
        AddFileDeferred(level, f, std::move(reader));
        SortAndRefreshLayout(level);
    }

    // 功能: 批量登记第一步——只把新 SST 追加进层容器（必要时扩容 levels），
    //       不排序、不刷新布局缓存。批末必须逐受影响层 SortAndRefreshLayout。
    // 原理: 大提交（compaction 一轮删/增数千文件）若逐文件排序+刷新，
    //   每次 O(n log n) 叠加成 O(k·n log n)，soak 实证与线性归并叠加致停摆；
    //   拆成「容器变更」与「排序刷新」两步后整批只做一次 O(n log n)。
    // 线程安全: 仅构建期由持 VersionSet::mu_ 的提交线程调用。
    void Version::AddFileDeferred(int level, const VersionEdit::FileMeta& f,
        std::shared_ptr<TableReader> reader) {
        if (level < 0)
            throw std::invalid_argument("SST level must be non-negative");
        const size_t target_level = static_cast<size_t>(level);
        if (target_level >= levels.max_size())
            throw std::length_error("SST level exceeds Version capacity");
        if (target_level >= levels.size()) levels.resize(target_level + 1);

        // 显式逐字段赋值，避免 FileMeta 后续新增成员时聚合初始化遗漏字段；
        // 值初始化先将标量置零，字符串/句柄保持空态，再填入持久化元数据。
        FileMeta m{};
        m.number = f.file_number;
        m.smallest_ikey = f.smallest_ikey;
        m.largest_ikey = f.largest_ikey;
        m.file_size = f.file_size;
        m.reader = std::move(reader);
        m.last_sequence = f.last_sequence;
        m.has_meta = m.reader && m.reader->HasMeta();
        m.meta_smallest_user = f.meta_smallest_user;
        m.meta_largest_user = f.meta_largest_user;
        // Q5 数据/元数据范围分离：meta 区覆盖范围单独记录，供 Overlapping 并集。
        m.meta_smallest_user = f.meta_smallest_user;
        m.meta_largest_user = f.meta_largest_user;
        levels[level].push_back(std::move(m));
    }

    // 功能: 批量登记收尾——对指定层做一次排序（L0 按文件号降序 / Ln 按
    //       smallest 升序）+ RefreshLevelLayout。最终状态与逐文件 AddFile
    //       完全一致：文件号与内部键全库唯一，排序无平局歧义，与登记顺序无关。
    // 线程安全: 仅构建期由持 mu_ 的提交线程调用；层号越界为无操作。
    void Version::SortAndRefreshLayout(int level) {
        if (level < 0 || level >= static_cast<int>(levels.size())) return;
        // 分支: L0 与 Ln 的排序键不同（文件号新→旧 vs key 升序），见 AddFile 头原理。
        if (level == 0) {
            std::sort(levels[level].begin(), levels[level].end(),
                [](const FileMeta& a, const FileMeta& b) {
                    return a.number > b.number;
                });
        }
        else {
            std::sort(levels[level].begin(), levels[level].end(),
                [](const FileMeta& a, const FileMeta& b) {
                    return CompareInternal(Slice(a.smallest_ikey),
                        Slice(b.smallest_ikey)) < 0;
                });
        }
        RefreshLevelLayout(level);
    }

    // 功能: 从指定层移除文件号匹配的 SST（compaction 淘汰输入文件），
    //       并 RefreshLevelLayout 同步布局标志与索引缓存。
    // 参数: level 层号（level < 0 抛 std::invalid_argument；level >= levels.size() 为无操作）；number 目标文件号。
    // 原理: erase-remove 惯用法一次线性扫完成删除，保持其余文件相对顺序。
    // 线程安全: 仅构建期由持 mu_ 的提交线程调用。
    void Version::RemoveFile(int level, uint64_t number) {
        RemoveFileDeferred(level, number);
        RefreshLevelLayout(level);
    }

    // 功能: 批量登记第一步——只从层容器移除文件号匹配的 SST，不刷新布局
    //       缓存；批末必须逐受影响层 SortAndRefreshLayout。level >= levels.size()
    //       为无操作，level < 0 抛 std::invalid_argument。
    // 原理: erase-remove 惯用法一次线性扫完成删除，保持其余文件相对顺序
    //   （删除不破坏既有序，批末排序只是幂等重排）。
    // 线程安全: 仅构建期由持 mu_ 的提交线程调用。
    void Version::RemoveFileDeferred(int level, uint64_t number) {
        if (level < 0)
            throw std::invalid_argument("SST level must be non-negative");
        if (static_cast<size_t>(level) >= levels.size()) return;
        auto& v = levels[level];
        v.erase(std::remove_if(v.begin(), v.end(),
            [number](const FileMeta& f) {
                return f.number == number;
            }),
            v.end());
    }

    // ============================================================================
    // RefreshLevelLayout：按真实 key 区间判定该层是否两两不相交
    //
    // 与 Options::compaction_style 无关：布局是历史写入策略留在磁盘上的事实，
    // 打开进程的配置可能完全不同。点查必须依据这里的结论选择二分或线性扫。
    // ============================================================================
    // 功能: 重算指定层的 level_disjoint 标志，并（5.2）同步重建该层
    //       by-number 降序索引缓存 order_by_number_。
    // 原理: 排序区间的不相交性只需相邻判定——按键升序后若所有相邻区间
    //   都不相交，则整层两两不相交（O(n) 而非 O(n²)）。降序索引在写侧
    //   一次排好，重叠层点查（DB::Get）直接按下标新→旧遍历，消除每次
    //   Get 的 vector 分配 + sort。仅 AddFile/RemoveFile/SortAndRefreshLayout
    //   （持 mu_ 的写侧）调用，发布后 Version 不可变，读者无锁共享两份缓存。
    // 参数: level 层号（越界为无操作）。
    // 线程安全: 写侧操作，调用者已持 VersionSet::mu_。
    // 注意: 判定按 user key（同 user key 不同 seq 也算重叠），因为点查
    //   以 user key 为目标；配置无关性见上方块注释（防静默丢数据）。
    void Version::RefreshLevelLayout(int level) {
        if (level < 0 || level >= static_cast<int>(levels.size())) return;
        if (level_disjoint.size() < levels.size())
            level_disjoint.resize(levels.size(), false);

        // 5.2：同步重建该层 by-number 降序索引，供重叠层点查顺序遍历。
        // 在写侧（AddFile/RemoveFile/SortAndRefreshLayout）调用，发布后读者无锁共享。
        if (order_by_number_.size() < levels.size())
            order_by_number_.resize(levels.size());
        {
            auto& order = order_by_number_[level];  // 该层下标按文件号降序的排列
            order.resize(levels[level].size());
            // 循环: 先填恒等排列 0..n-1，再按文件号降序排下标（不搬动 FileMeta）。
            for (size_t i = 0; i < order.size(); ++i) order[i] = static_cast<uint32_t>(i);
            const auto& lv = levels[level];
            std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
                return lv[a].number > lv[b].number;
            });
        }

        const auto& v = levels[level];
        // 分支: 0/1 个文件必然两两不相交，直接标记并返回。
        if (v.size() <= 1) { level_disjoint[level] = true; return; }

        // a 在 b 左侧且区间相交 ⇔ a.largest_user >= b.smallest_user
        // intersects: 相邻区间相交判定；直接比 Slice（无 ToString 拷贝）。
        const auto intersects = [](const FileMeta& a, const FileMeta& b) {
            return CompareUserKeys(UserKeyOf(Slice(a.largest_ikey)),
                UserKeyOf(Slice(b.smallest_ikey))) >= 0;
        };

        // 分支: L0 主列表按文件号排序（非 key 序），需先按键排副本再相邻判定；
        // Ln 主列表已按 smallest 升序，直接相邻判定。
        if (level == 0) {
            // L0 按文件号排序，先按键排一份副本再相邻判定。L0 文件数很小。
            std::vector<const FileMeta*> by_key;  // 指针副本，避免拷贝元数据
            by_key.reserve(v.size());
            // 循环: 收集该层全部文件指针（L0 文件数受 level0_trigger 约束，很小）。
            for (const auto& f : v) by_key.push_back(&f);
            std::sort(by_key.begin(), by_key.end(),
                [](const FileMeta* a, const FileMeta* b) {
                    return CompareInternal(Slice(a->smallest_ikey),
                        Slice(b->smallest_ikey)) < 0;
                });
            // 循环: 相邻区间逐对判定；一旦发现相交立即判 false 返回（短路）。
            for (size_t i = 1; i < by_key.size(); ++i) {
                if (intersects(*by_key[i - 1], *by_key[i])) {
                    level_disjoint[level] = false;
                    return;
                }
            }
        }
        else {
            // 非 0 层已按 smallest 升序：只要相邻文件都不相交，整层就不相交。
            // 循环: 相邻逐对判定，发现相交短路返回；扫完即整层不相交。
            for (size_t i = 1; i < v.size(); ++i) {
                if (intersects(v[i - 1], v[i])) {
                    level_disjoint[level] = false;
                    return;
                }
            }
        }
        level_disjoint[level] = true;
    }

    // 功能: 找出指定层与 [smallest, largest] 区间相交的全部文件
    //       （compaction 选输入文件、BuildL0/BuildLevel 共用）。
    // 原理: 4.4 指针化——返回指向本 Version 内 FileMeta 的 const 指针，
    //   避免按值拷贝两个 ikey 字符串与 shared_ptr<TableReader>（原子引用
    //   计数增减）。Version 发布后不可变，指针在其生命周期内稳定；调用方
    //   持 shared_ptr<const Version> 保活即可安全使用。
    //   区间相交判定：file.largest >= smallest && file.smallest <= largest，
    //   全部按 user key 直接比 Slice（5.3，无 ToString 堆分配）。
    // 参数: level 层号（level >= levels.size() 返回空；负层号未检查）；smallest/largest 内部键（内部取 UserKeyOf）。
    // 返回: 相交文件指针列表（保持该层存储顺序，可能为空）。
    // 线程安全: const 只读，可并发。
    std::vector<const Version::FileMeta*> Version::Overlapping(
        int level, const std::string& smallest, const std::string& largest) const {
        // 4.4：输出 const FileMeta*，消除字符串键与 shared_ptr 的按值拷贝。
        std::vector<const FileMeta*> out;
        if (level >= static_cast<int>(levels.size())) return out;
        Slice smallest_user = UserKeyOf(Slice(smallest));  // 查询区间下界（user key 视图）
        Slice largest_user = UserKeyOf(Slice(largest));    // 查询区间上界
        // 循环: 线性扫该层全部文件，双向区间判定收集相交者；扫完层尾终止。
        for (const auto& f : levels[level]) {
            Slice file_smallest_user = UserKeyOf(Slice(f.smallest_ikey));
            Slice file_largest_user = UserKeyOf(Slice(f.largest_ikey));
            // Q5 数据/元数据范围分离：有效区间 = 数据范围 ∪ meta 范围。否则
            // 宽 range tombstone 跨出数据范围时，compaction 会漏选该文件 → rt
            // 丢失、已删除键复活。meta 范围空则退化为纯数据范围（普通文件/flush 产物）。
            Slice eff_smallest = file_smallest_user;
            Slice eff_largest = file_largest_user;
            if (!f.meta_smallest_user.empty() &&
                CompareUserKeys(Slice(f.meta_smallest_user), eff_smallest) < 0)
                eff_smallest = Slice(f.meta_smallest_user);
            if (!f.meta_largest_user.empty() &&
                CompareUserKeys(Slice(f.meta_largest_user), eff_largest) > 0)
                eff_largest = Slice(f.meta_largest_user);
            // 分支: 有效区间与查询区间有交集 → 收指针（不拷贝元数据）。
            if (CompareUserKeys(eff_largest, smallest_user) >= 0 &&
                CompareUserKeys(eff_smallest, largest_user) <= 0) {
                out.push_back(&f);
            }
        }
        return out;
    }

    // 功能: 返回某层按文件号降序（新→旧）的下标索引（5.2 缓存），
    //       供重叠层点查按最新优先顺序遍历，避免每次 Get 现场排序。
    // 原理: 索引在写侧 RefreshLevelLayout 中随 AddFile/RemoveFile 同步重建，
    //   发布后不可变；读侧零成本引用返回（无分配、无锁）。
    // 参数: level 层号。返回: 下标数组引用；层号非法返回静态空向量。
    // 线程安全: const 只读，可并发；引用有效期同 Version 生命周期。
    const std::vector<uint32_t>& Version::OrderByNumberDesc(int level) const {
        static const std::vector<uint32_t> kEmpty;  // 非法层号的兜底空索引（进程级共享只读）
        if (level < 0 || level >= static_cast<int>(order_by_number_.size()))
            return kEmpty;
        return order_by_number_[level];
    }

    // ============================================================================
    // VersionSet
    // ============================================================================

    // 功能: 建空 VersionSet：预置 max_levels 层空列表，各层标记 disjoint
    //       （空层平凡不相交），当前版本为空库快照。
    // 参数: db_path 库目录；opt 配置副本；cache 全库共享 block cache
    //       （传给此后打开的每个 TableReader）。
    // 线程安全: 构造期单线程。注意: 构造后须调用 Recover 才有真实状态。
    VersionSet::VersionSet(std::string db_path, const Options& opt,
        std::shared_ptr<ShardedLRUCache> cache)
        : db_path_(std::move(db_path)), opt_(opt), cache_(std::move(cache)) {
        if (opt_.max_levels <= 0)
            throw std::invalid_argument("max_levels must be positive");
        current_ = std::make_shared<Version>();
        current_->levels.resize(opt_.max_levels);
        current_->level_disjoint.assign(opt_.max_levels, true);
    }

    // 默认析构：manifest_file_ 等 RAII 成员自动关闭；无自定义清理逻辑。
    VersionSet::~VersionSet() = default;

    // 功能: 启动恢复——读 CURRENT 定位 MANIFEST → 整文件读入逐条回放
    //       VersionEdit（map 折叠 AddFile/DeleteFile 得最终有效文件集）→
    //       OpenBatch 并行打开 SST 装入 Version → 推进文件号 → 重开
    //       MANIFEST 供追加 → 清理未被引用的孤儿 SST 与孤儿 MANIFEST。
    // 原理: MANIFEST 是增量日志，同一文件可能先 Add 后 Delete；在 map 上
    //   折叠（Add 覆盖 / Delete 剔除）保证只打开当前有效文件。回放在
    //   内存一次完成，OpenBatch 把逐文件串行 open+read 变成批量并行 I/O。
    // 返回: OK / Corruption（元数据损坏、SST 缺失）/ IOError。
    // 线程安全: 内部持 mu_；应在 DB 启动期单线程调用。
    // 注意: 无 CURRENT 且目录无 SST/MANIFEST/非空规范 WAL → 初始化空库快照；
    //   有 SST/MANIFEST 却无 CURRENT → 判损坏（不能凭空猜元数据）。
    //   只有非空规范 WAL（wal.log，或严格解析的 WAL-<代际>[_<段号>].log）
    //   却无 CURRENT：普通 Open 不写任何元数据并拒开（legacy 迁移必须走
    //   显式入口）；migrate_legacy_wal_tracking 才允许先落空快照再由 DB
    //   构造期重放 WAL。只读打开发现非空规范 WAL 时不写盘，交给构造期在
    //   内存中重放。空的规范 WAL 仍初始化快照；畸形 WAL-*.log 不在此拒开，
    //   由构造期抛出 malformed WAL segment filename。
    // B.6 read_only=true：只读打开，恢复全程零文件改动（见头文件声明注释）。
    Status VersionSet::Recover(bool read_only) {
        std::lock_guard lk(mu_);
        auto fs = FileSystem::Default();

        std::string current_path = db_path_ + "/CURRENT";

        Status current_exists = fs->FileExists(current_path);
        // 分支: CURRENT 不存在——无非空规范 WAL 则初始化新库；已有编号
        // SST/MANIFEST 则损坏；非空规范 WAL 则拒写（见下方）。
        if (current_exists.IsNotFound()) {
            // 先列目录再决定是否写快照。只读打开无 CURRENT 时，没有非空
            // 规范 WAL 则拒开；若已有非空规范 WAL，则零写入返回，由 DB
            // 构造期重放（只读抢救）。
            std::vector<std::string> children;
            Status children_st = fs->GetChildren(db_path_, &children);
            if (!children_st.ok()) {
                if (read_only)
                    return Status::Corruption(
                        "read-only open requires an existing database (no CURRENT)");
                return children_st;
            }
            // 循环: SST/MANIFEST 编号文件说明元数据丢失，拒绝当新库打开。
            // 只有非空的规范 WAL 才拦住写快照。空 wal.log / 空 WAL-<代际>.log
            // 是编号夹具；畸形别名留给构造期按文件名拒绝。GetFileSize 的
            // 真实 I/O 错误原样返回，不得当成空文件放行。
            bool nonempty_canonical_wal = false;
            for (const auto& name : children) {
                uint64_t number = 0;
                if (ParseNumberedFile(name, "", ".sst", &number) ||
                    ParseNumberedFile(name, "MANIFEST-", "", &number))
                    return Status::Corruption(
                        "database metadata exists without CURRENT");
                if (!IsCanonicalWalName(name)) continue;
                uint64_t size = 0;
                Status size_st = fs->GetFileSize(db_path_ + "/" + name, &size);
                if (!size_st.ok()) return size_st;
                if (size > 0) nonempty_canonical_wal = true;
            }
            if (nonempty_canonical_wal && !opt_.migrate_legacy_wal_tracking) {
                if (read_only) return Status::OK();
                return Status::Corruption(
                    "legacy WAL database requires explicit migration: call "
                    "DB::MigrateLegacyWalTracking (ordinary Open refuses to "
                    "change recovery semantics)");
            }
            if (read_only)
                return Status::Corruption(
                    "read-only open requires an existing database (no CURRENT)");
            return WriteSnapshotLocked();
        }
        if (!current_exists.ok()) return current_exists;

        // 读 CURRENT：内容仅一行 "MANIFEST-<号>"，据此定位当前元数据日志。
        std::string manifest_name;
        {
            std::unique_ptr<RandomAccessFile> rf;
            Status st = fs->NewRandomAccessFile(current_path, &rf);
            if (!st.ok()) return st;
            uint64_t size = rf->Size();
            // 分支: CURRENT 只存一个文件名，0 或 >256 字节必为损坏。
            // 256 为文件名长度上界的宽松估计（"MANIFEST-"+u64 十进制远小于此）。
            if (size == 0 || size > 256)
                return Status::Corruption("bad CURRENT size");
            std::string buf(size, '\0');
            Slice result;
            st = rf->Read(0, size, &result, buf.data());
            if (!st.ok()) return st;
            if (result.size() != size)
                return Status::IOError("short read from CURRENT");
            manifest_name = std::move(buf);
            // 循环: 剥掉尾部换行符（兼容带 \n/\r\n 的 CURRENT），空串即停。
            while (!manifest_name.empty() &&
                (manifest_name.back() == '\n' || manifest_name.back() == '\r'))
                manifest_name.pop_back();
            if (!ParseNumberedFile(manifest_name, "MANIFEST-", "", &manifest_number_))
                return Status::Corruption("invalid MANIFEST name in CURRENT");
        }

        // 读 MANIFEST：整文件一次读入内存，随后逐条解码回放。
        std::string manifest_path = db_path_ + "/" + manifest_name;
        std::unique_ptr<RandomAccessFile> mrf;
        Status st = fs->NewRandomAccessFile(manifest_path, &mrf);
        if (!st.ok()) return Status::IOError("cannot open MANIFEST: " + manifest_path);

        uint64_t manifest_size = mrf->Size();
        // 分支: 空文件或超出 size_t 表达范围 → 损坏（32 位平台防截断）。
        if (manifest_size == 0 || manifest_size > (std::numeric_limits<size_t>::max)())
            return Status::Corruption("invalid MANIFEST size");
        std::string data(static_cast<size_t>(manifest_size), '\0');
        Slice result;
        st = mrf->Read(0, manifest_size, &result, data.data());
        if (!st.ok()) return st;
        if (result.size() != manifest_size)
            return Status::IOError("short read from MANIFEST");

        // ========================================================================
        // 解码 VersionEdit，用 map 维护最终状态
        //
        // 关键修复：
        //   AddFile → final_files[num] = meta
        //   DeleteFile → final_files.erase(num)
        //
        // 解码完成后，final_files 只包含当前有效的 SST（不含被 Compaction 删除的）。
        // 上一版用 vector 累积所有历史 AddFile，没有剔除 DeleteFile，导致
        // OpenBatch 去打开已被删除的文件。
        // ========================================================================
        // final_files: 文件号 → 元数据的折叠表；回放结束即当前有效 SST 全集。
        std::map<uint64_t, VersionEdit::FileMeta> final_files;

        size_t p = 0;       // MANIFEST 字节游标（记录边界推进）
        size_t decoded = 0; // 已成功回放的记录条数（0 条视为损坏）
        // B.5: kTruncateTail 允许对尾部半写做「备份+截断」修复；kStrict（默认）
        //   任何截断立即报 Corruption（现行为，逐字节一致）。
        // B.6: 只读打开永不修复文件——即使配置 kTruncateTail 也退化为 kStrict。
        const bool allow_tail_repair = !read_only &&
            opt_.manifest_recovery_mode == ManifestRecoveryMode::kTruncateTail;
        bool tail_truncated = false;  // 命中尾部半写且模式允许修复（出循环后截断）
        size_t record_start = 0;      // 当前记录起始偏移 = 最后完整记录末尾（截断点）
        // 循环: 逐条消费记录直到文件末尾。每轮：解析长度头（判 v1/v2）→
        // v2 读 CRC 并校验 → 解码 edit → 折叠进最终状态。中部损坏（CRC 不符/
        // 解码失败）两模式都报 Corruption；尾部半写按模式分流（见上）。
        while (p < data.size()) {
            record_start = p;
            if (data.size() - p < sizeof(uint32_t)) {
                // 分支: 尾部长度头残缺。修复模式出循环截断；严格模式拒开。
                if (allow_tail_repair) { tail_truncated = true; break; }
                return Status::Corruption("truncated MANIFEST record header");
            }
            uint32_t header;
            std::memcpy(&header, data.data() + p, sizeof(header));
            p += sizeof(header);
            // 关键: 长度头最高位区分 v2（带 CRC+版本字节）与旧 v1（裸长度）。
            bool versioned = (header & kManifestV2Flag) != 0;
            uint32_t len = versioned ? (header & ~kManifestV2Flag) : header;
            uint32_t expected_crc = 0;
            // 分支: v2 记录多一个 u32 CRC 头；v1 无 CRC（历史兼容只读）。
            if (versioned) {
                if (data.size() - p < sizeof(expected_crc)) {
                    // 分支: v2 CRC 头半写。同上按模式分流。
                    if (allow_tail_repair) { tail_truncated = true; break; }
                    return Status::Corruption("truncated MANIFEST checksum");
                }
                std::memcpy(&expected_crc, data.data() + p, sizeof(expected_crc));
                p += sizeof(expected_crc);
            }
            if (len > data.size() - p) {
                // 分支: 载荷半写（长度头承诺的字节超出文件剩余）。按模式分流。
                if (allow_tail_repair) { tail_truncated = true; break; }
                return Status::Corruption("truncated MANIFEST record");
            }
            // 关键: 先验 CRC 再解码，位翻转/半写记录在解析前被拦截。
            if (versioned && CRC32C::Compute(data.data() + p, len) != expected_crc)
                return Status::Corruption("MANIFEST checksum mismatch");

            VersionEdit edit;
            if (!DecodeManifestRecord(data.data() + p, len, versioned, &edit))
                return Status::Corruption("invalid MANIFEST record");
            if (edit.HasLastSequence() &&
                edit.LastSequence() > kMaxAssignableSequenceNumber)
                return Status::Corruption("MANIFEST last sequence exceeds the 56-bit internal-key domain");
            const auto valid_manifest_level = [this](int level) noexcept {
                return level >= 0 && level < opt_.max_levels;
            };
            for (const auto& deleted : edit.DeletedFiles()) {
                if (!valid_manifest_level(deleted.first))
                    return Status::Corruption("MANIFEST delete references an invalid SST level");
                if (deleted.second == 0)
                    return Status::Corruption("MANIFEST delete references SST file number zero");
            }
            for (const auto& added : edit.AddedFiles()) {
                if (!valid_manifest_level(added.level))
                    return Status::Corruption("MANIFEST add references an invalid SST level");
                if (added.file_number == 0)
                    return Status::Corruption("MANIFEST add references SST file number zero");
            }
            p += len;
            ++decoded;

            // 元数据字段按「后写覆盖」回放；文件号取历史最大（防回退重发）。
            if (edit.HasLastSequence()) {
                if (edit.LastSequence() < last_sequence_)
                    return Status::Corruption("MANIFEST last sequence regressed");
                last_sequence_ = edit.LastSequence();
            }
            if (edit.HasLogNumber()) {
                if (edit.LogNumber() < log_number_)
                    return Status::Corruption("MANIFEST log number regressed");
                log_number_ = edit.LogNumber();
            }
            if (edit.HasNextFileNumber())
                next_file_number_ = std::max(next_file_number_, edit.NextFileNumber());

            // kSnapshot generation 事件是检查点镜像，而非
            // 普通的状态转换。它只能出现在 MANIFEST 的第一条
            // 完整记录中；后续记录必须使用 create/publish/
            // obsolete 转换，避免回放静默替换历史。
            const bool is_initial_manifest_record = (decoded == 1);
            Status wal_metadata_status = ApplyWalMetadataEdits(edit,
                &wal_generations_, &wal_tracking_enabled_,
                &wal_legacy_max_generation_, log_number_, next_file_number_,
                true, is_initial_manifest_record);
            if (!wal_metadata_status.ok()) return wal_metadata_status;

            // 关键: Delete 的 level 是磁盘语义的一部分，必须与当前文件
            // 元数据一致。运行期 RemoveFileDeferred 按 (level, number) 删除；
            // Recover 若只按 number 删除，会让内存提交与重开回放分叉。
            std::set<uint64_t> deleted_numbers_in_record;
            for (const auto& df : edit.DeletedFiles()) {
                if (!deleted_numbers_in_record.insert(df.second).second)
                    return Status::Corruption(
                        "MANIFEST deletes the same SST file number more than once");
                auto it = final_files.find(df.second);
                // MF-D3: 删除不存在的文件号必须拒绝，与运行期提交校验同口径。
                // 静默忽略会让伪造/损坏的删除编辑通过回放，内存提交与重开
                // 恢复分叉；fail-closed 拒开保留全部取证材料（严格模式不改字节）。
                if (it == final_files.end())
                    return Status::Corruption(
                        "MANIFEST delete references a nonexistent SST file number");
                if (it->second.level != df.first)
                    return Status::Corruption(
                        "MANIFEST delete level does not match the live SST");
                final_files.erase(it);
            }
            // 一个文件号在同一时刻只能对应一张 live SST。合法 trivial move
            // 已先 Delete 旧层，再 Add 同号新层；除此之外重复 Add 必须拒绝。
            for (const auto& af : edit.AddedFiles()) {
                if (final_files.find(af.file_number) != final_files.end())
                    return Status::Corruption(
                        "MANIFEST adds an SST file number that is already live");
                final_files.emplace(af.file_number, af);
            }
        }
        // B.5: 尾部半写修复（仅 kTruncateTail 且至少回放过一条完整记录）。
        //   顺序不可颠倒：先把原始字节全量备份并 Sync，成功后才动原文件——
        //   备份失败拒绝修复、原文件保持原样（宁可拒开也不丢取证材料）。
        if (tail_truncated && decoded > 0) {
            const std::string backup_path = manifest_path + ".corrupt-bak";
            std::unique_ptr<WritableFile> backup;
            st = fs->NewWritableFile(backup_path, &backup);
            if (st.ok()) st = backup->Append(Slice(data));
            if (st.ok()) st = backup->Sync();
            backup.reset();  // 显式关闭备份句柄（析构亦自动关闭）
            if (!st.ok())
                return Status::IOError(
                    "cannot back up MANIFEST before tail repair: " + st.ToString());
            // 仅备份文件内容还不够：在截断唯一的原始 MANIFEST 副本之前，
            // 必须先把该备份的目录项持久化。
            st = fs->SyncDir(db_path_);
            if (!st.ok())
                return Status::IOError(
                    "cannot persist MANIFEST backup before tail repair: " + st.ToString());
            st = fs->TruncateFile(manifest_path, record_start);
            if (!st.ok()) return st;
            // POSIX ftruncate 在文件 Sync 之前并不持久。必须重新打开并
            // Sync，然后才能继续恢复或允许后续向 MANIFEST 追加。
            std::unique_ptr<WritableFile> repaired_manifest;
            st = fs->NewAppendableFile(manifest_path, &repaired_manifest);
            if (!st.ok()) return st;
            st = repaired_manifest->Sync();
            if (!st.ok()) return st;
            // 审计: 修复动作必须留痕（原始字节在备份文件中，可人工回退）。
            std::fprintf(stderr,
                "[Recover] MANIFEST tail repair: truncated %llu -> %llu bytes, backup: %s\n",
                (unsigned long long)manifest_size, (unsigned long long)record_start,
                backup_path.c_str());
        }
        // 分支: 一条有效记录都没有 → MANIFEST 损坏（正常库至少有初始快照）。
        if (decoded == 0)
            return Status::Corruption("MANIFEST contains no valid records");

        // 按目录实际最大号兜底推进文件号（防崩溃窗口导致重发已用号）。
        std::vector<std::string> children;
        st = fs->GetChildren(db_path_, &children);
        if (!st.ok()) return st;
        st = UpdateNextFileNumber(children, &next_file_number_);
        if (!st.ok()) return st;
        reserved_file_number_end_ = next_file_number_;  // 目录扫描后视为已持久化上界
        manifest_records_ = decoded;      // 记录数（触发截断阈值用）
        // 字节数（触发截断阈值用）；尾部修复后按截断后的实际长度计。
        manifest_bytes_ = tail_truncated ? record_start : manifest_size;

        // ========================================================================
        // 从 final_files 构建最终待打开列表
        // ========================================================================
        std::vector<VersionEdit::FileMeta> pending_metas;  // 折叠后的有效元数据
        std::vector<std::string> paths;                    // 与之一一对应的文件路径
        pending_metas.reserve(final_files.size());
        paths.reserve(final_files.size());
        // 循环: 把折叠表展开成平行数组（map 按文件号升序，确定性顺序）。
        for (auto& [num, meta] : final_files) {
            pending_metas.push_back(meta);
            paths.push_back(db_path_ + "/" + std::to_string(num) + ".sst");
        }

        // ========================================================================
        // OpenBatch 并行打开最终 SST
        // ========================================================================
        std::vector<VersionEdit::FileMeta> missing_metas;  // 打开失败（缺失）的引用

        // 分支: 空库无文件可开，跳过整段。
        if (!pending_metas.empty()) {
            std::vector<std::shared_ptr<TableReader>> readers;
            Status open_st = TableReader::OpenBatch(paths, cache_, &readers);
            // 分支: 硬失败（I/O 错误/损坏）直接返回，保留 MANIFEST 不动。
            if (!open_st.ok()) {
                std::fprintf(stderr, "[Recover] OpenBatch hard failure: %s\n",
                    open_st.ToString().c_str());
                return open_st;
            }

            // 循环: 逐个装入打开成功的 reader；null 项 = 文件缺失，先收集
            // 后统一报错（软失败与硬失败分开处理）。批量登记：deferred 只改
            // 容器，批末逐层一次排序+刷新——数万文件重开库时避免逐文件
            // O(n log n) 叠加成 O(n² log n) 的启动停摆。
            std::vector<bool> touched;
            for (size_t i = 0; i < pending_metas.size(); ++i) {
                if (!readers[i]) {
                    missing_metas.push_back(pending_metas[i]);
                    continue;
                }
                if (readers[i]->FileNumber() != pending_metas[i].file_number ||
                    readers[i]->FileSize() != pending_metas[i].file_size)
                    return Status::Corruption(
                        "MANIFEST SST number/size metadata does not match the actual file: " +
                        paths[i]);
                // B16：上面的回放已把每条记录的 LastSequence 折叠进
                // last_sequence_，因此可以在这里做采样交叉校验。
                // 不含 tag6 的旧元数据 last_sequence=0 → 跳过逐文件上界。
                Status range_st = readers[i]->ValidateKeyRange(
                    pending_metas[i].smallest_ikey, pending_metas[i].largest_ikey,
                    pending_metas[i].meta_smallest_user, pending_metas[i].meta_largest_user,
                    last_sequence_, pending_metas[i].last_sequence);
                if (!range_st.ok()) {
                    // 拒开语义不变（fail-closed），消息补充文件号与首块偏移，
                    // 与 IntegrityReport 的 first_error_* 定位口径对齐，便于排障。
                    const std::string where = " (SST " +
                        std::to_string(pending_metas[i].file_number) +
                        ", first data block offset " +
                        std::to_string(readers[i]->FirstDataBlockOffset()) + ")";
                    if (range_st.IsCorruption())
                        return Status::Corruption(range_st.message() + where);
                    return Status::IOError(
                        "cannot validate MANIFEST SST key range: " + range_st.ToString() + where);
                }
                readers[i]->SetFilterTelemetry(filter_telemetry_);
                const int lv = pending_metas[i].level;
                current_->AddFileDeferred(lv, pending_metas[i],
                    std::move(readers[i]));
                if (lv >= 0) {
                    if (static_cast<size_t>(lv) >= touched.size())
                        touched.resize(lv + 1, false);
                    touched[lv] = true;
                }
            }
            // 循环: 批末逐受影响层一次排序+刷新，最终布局与逐文件 AddFile 一致。
            for (size_t lv = 0; lv < touched.size(); ++lv)
                if (touched[lv])
                    current_->SortAndRefreshLayout(static_cast<int>(lv));
        }

        // 分支: MANIFEST 引用了不存在的 SST → 数据不完整，判损坏拒开库。
        if (!missing_metas.empty())
            return Status::Corruption("MANIFEST references missing SST files");

        // ========================================================================
        // 诊断日志：回放条数、序列号、装入/缺失文件数，便于排障。
        // ========================================================================
        std::fprintf(stderr,
            "[Recover] decoded %zu records, seq=%llu, loaded=%zu, missing=%zu\n",
            decoded, (unsigned long long)last_sequence_,
            pending_metas.size() - missing_metas.size(), missing_metas.size());
        // 循环: 逐层打印非空层的文件数（启动诊断，非热路径）。
        for (size_t i = 0; i < current_->levels.size(); ++i) {
            if (!current_->levels[i].empty())
                std::fprintf(stderr, "[Recover]   L%zu: %zu files\n",
                    i, current_->levels[i].size());
        }

        // B.6: 只读打开到此为止——不重开追加句柄（NewAppendableFile 会改动
        // 目录项/创建缺失文件）、不做孤儿清理（DeleteFile 违反零改动契约）。
        // 孤儿 SST 留给下次读写打开时回收；只读实例只是快照读者。
        if (read_only) return Status::OK();

        // ========================================================================
        // 打开 MANIFEST 用于后续追加（Recover 用只读句柄，提交需追加句柄）
        // ========================================================================
        st = fs->NewAppendableFile(manifest_path, &manifest_file_);
        if (!st.ok()) return Status::IOError("cannot reopen MANIFEST for append");

        // ========================================================================
        // 孤儿清理（MF-D1）：删除当前 Version 未引用的严格编号 SST，以及
        // CURRENT 未指向的严格编号 MANIFEST。
        // 孤儿来源：崩溃发生在 SST 写完但 edit 未提交、或 compaction 提交
        // 后旧文件删除未完成；MANIFEST 孤儿来自快照切换成功但旧文件删除
        // 失败/未完成（WriteSnapshotLocked 的回收兜底）。这些文件不被任何
        // 版本或 CURRENT 引用，可安全回收。
        // 安全前提：CURRENT 已完整回放且追加句柄已重开，唯一权威 MANIFEST
        // 就是 manifest_number_；严格 "MANIFEST-纯数字" 匹配保证修复备份
        // （MANIFEST-<n>.corrupt-bak）与其他非编号文件绝不被误删。文件号
        // 游标已在 Recover 的 UpdateNextFileNumber 按目录最大号推进，删除不会导致号复用。
        // ========================================================================
        std::set<uint64_t> live;  // 当前版本引用的全部文件号（存活集合）
        // 循环: 双层遍历所有层所有文件，收集存活文件号。
        for (const auto& level : current_->levels)
            for (const auto& file : level) live.insert(file.number);

        std::vector<std::string> cleanup_children;
        st = fs->GetChildren(db_path_, &cleanup_children);
        if (!st.ok()) return st;
        // 循环: 扫目录删孤儿。分支: 非严格编号名字（"数字.sst" /
        // "MANIFEST-纯数字"）或仍被引用（存活 SST / 当前 MANIFEST）→ 跳过
        // （绝不碰非编号文件与存活文件）；已不存在（NotFound）容忍继续。
        for (const auto& name : cleanup_children) {
            uint64_t number = 0;
            const bool orphan_sst =
                ParseNumberedFile(name, "", ".sst", &number) && !live.count(number);
            const bool orphan_manifest = !orphan_sst &&
                ParseNumberedFile(name, "MANIFEST-", "", &number) &&
                number != manifest_number_;
            if (!orphan_sst && !orphan_manifest) continue;
            st = fs->DeleteFile(db_path_ + "/" + name);
            if (!st.ok() && !st.IsNotFound()) return st;
        }

        return Status::OK();
    }

    // ============================================================================
    // LogAndApply：加锁包装
    // ============================================================================
    // 功能: 原子提交一次版本变更（外部入口）：持 mu_ 后转 LogAndApplyLocked。
    // 线程安全: 内部持 mu_；flush 与 compaction 的提交在此串行化，
    //   保证 MANIFEST 记录顺序与版本发布顺序一致（提交顺序不可乱）。
    Status VersionSet::LogAndApply(
        VersionEdit* edit,
        const std::vector<std::shared_ptr<TableReader>>& readers) {
        std::lock_guard lk(mu_);
        return LogAndApplyLocked(edit, readers);
    }

    // ============================================================================
    // LogAndApplyLocked：无锁实现，调用者已持有 mu_
    // ============================================================================
    // 功能: 提交核心——先构建候选版本，再写日志，后发布：
    //   ① 在写日志之前拷贝 current_ 生成候选 Version，应用删/增文件并刷新布局
    //     （候选构建失败则不触碰 MANIFEST）；
    //   ② AppendEditLocked 把 edit 追加进 MANIFEST 并 Sync（持久化是提交前提）；
    //   ③ 更新元数据字段并整体替换 current_，发布预先构建好的版本；
    //   ④ 视阈值截断 MANIFEST（提交后尽力而为）：失败且提交状态仍确定时返回 OK，
    //     编辑已在旧 MANIFEST 里，调用方不得据此删掉刚登记的 SST。
    //   仅 commit_state_uncertain_ 时把错误上抛。
    // 原理: 关键: 顺序不可颠倒——日志失败则内存状态分毫不动（崩溃回放
    //   与内存状态始终一致）；若先改内存后写日志，日志失败会留下磁盘上
    //   不存在的版本。copy-on-write 让在途读者继续用旧 Version（shared_ptr
    //   保活），发布只是指针替换，读侧无锁。
    // 参数: edit 变更内容；readers 与 AddedFiles() 一一对应的已打开读取器
    //   （数量不符报 InvalidArgument；元素可为 null——仅元数据变更）。
    // 返回: OK / IOError（含 commit 状态不确定）/ 其它错误。
    // 线程安全: 调用者已持 mu_。
    Status VersionSet::LogAndApplyLocked(
        VersionEdit* edit,
        const std::vector<std::shared_ptr<TableReader>>& readers) {
        if (readers.size() != edit->AddedFiles().size())
            return Status::InvalidArgument("reader count mismatch");
        const auto valid_level = [this](int level) noexcept {
            return level >= 0 && level < opt_.max_levels;
        };
        // B16：本次 edit 将提交的序列号上界（与下面的
        // new_last_sequence 使用同一表达式；回退仍会在那里被拒绝）。
        const uint64_t candidate_last_sequence = edit->HasLastSequence()
            ? edit->LastSequence() : last_sequence_;
        for (size_t i = 0; i < edit->AddedFiles().size(); ++i) {
            const auto& added = edit->AddedFiles()[i];
            if (!valid_level(added.level))
                return Status::InvalidArgument("add references an invalid SST level");
            if (!readers[i] || readers[i]->FileNumber() != added.file_number ||
                readers[i]->FileSize() != added.file_size)
                return Status::InvalidArgument(
                    "added SST reader number/size does not match VersionEdit metadata");
            // 不得持久化发布这样的 Version：其 MANIFEST 区间可能隐藏
            // 已构建 SST 中的记录。恢复时会重复这项校验，
            // 但等到重开才做会让此间的点查结果不正确。
            Status range_st = readers[i]->ValidateKeyRange(
                added.smallest_ikey, added.largest_ikey,
                added.meta_smallest_user, added.meta_largest_user,
                candidate_last_sequence, added.last_sequence);
            if (!range_st.ok()) {
                if (range_st.IsCorruption()) return range_st;
                return Status::IOError(
                    "cannot validate added SST key range: " + range_st.ToString());
            }
        }
        if (commit_state_uncertain_)
            return Status::IOError("MANIFEST commit state is uncertain; reopen database");

        // 构建候选版本之前先校验文件身份语义。文件号在
        // 一个 Version 内全局唯一；运行期 DeleteFile 同时按 level
        // 和 number 定位，因此 MANIFEST 恢复必须采用同一规则。
        if (!edit->DeletedFiles().empty() || !edit->AddedFiles().empty()) {
            try {
                std::unordered_map<uint64_t, int> current_levels;
                size_t current_files = 0;
                for (const auto& level : current_->levels)
                    current_files += level.size();
                current_levels.reserve(current_files);
                for (size_t level = 0; level < current_->levels.size(); ++level) {
                    for (const auto& file : current_->levels[level]) {
                        if (!current_levels.emplace(file.number,
                            static_cast<int>(level)).second)
                            return Status::Corruption(
                                "current Version contains duplicate SST file numbers");
                    }
                }

                std::unordered_map<uint64_t, int> deleted_levels;
                deleted_levels.reserve(edit->DeletedFiles().size());
                for (const auto& deleted : edit->DeletedFiles()) {
                    if (!valid_level(deleted.first))
                        return Status::InvalidArgument(
                            "delete references an invalid SST level");
                    if (deleted.second == 0)
                        return Status::InvalidArgument("delete references SST file number zero");
                    if (!deleted_levels.emplace(deleted.second, deleted.first).second)
                        return Status::InvalidArgument(
                            "VersionEdit deletes the same SST file number more than once");
                    const auto current = current_levels.find(deleted.second);
                    // MF-D3: 删除必须指向当前版本中真实存在的文件。不存在即
                    // 拒绝（伪造/陈旧删除编辑不得进入 MANIFEST）；校验在
                    // Append 之前，失败不触碰日志与当前 Version。
                    if (current == current_levels.end())
                        return Status::InvalidArgument(
                            "delete references a nonexistent SST file number");
                    if (current->second != deleted.first)
                        return Status::InvalidArgument(
                            "delete level does not match the live SST file");
                }

                std::unordered_map<uint64_t, bool> added_numbers;
                added_numbers.reserve(edit->AddedFiles().size());
                for (const auto& added : edit->AddedFiles()) {
                    if (added.file_number == 0)
                        return Status::InvalidArgument("add references SST file number zero");
                    if (!added_numbers.emplace(added.file_number, true).second)
                        return Status::InvalidArgument(
                            "VersionEdit adds the same SST file number more than once");
                    const auto current = current_levels.find(added.file_number);
                    if (current != current_levels.end()) {
                        const auto deleted = deleted_levels.find(added.file_number);
                        if (deleted == deleted_levels.end() ||
                            deleted->second != current->second)
                            return Status::InvalidArgument(
                                "VersionEdit adds an SST file number that is already live");
                    }
                }
            }
            catch (const std::exception& e) {
                std::fprintf(stderr,
                    "[VersionSet] file identity validation failed: %s\n", e.what());
                return Status(Code::kIOError);
            }
            catch (...) {
                std::fprintf(stderr,
                    "[VersionSet] file identity validation failed\n");
                return Status(Code::kIOError);
            }
        }

        // 在持久化提交之前构建完整的后继版本。Append+Sync 成功后，
        // 版本发布路径上不得再进行任何内存分配、排序或布局刷新。
        std::shared_ptr<Version> new_version;
        const uint64_t new_last_sequence = edit->HasLastSequence()
            ? edit->LastSequence() : last_sequence_;
        if (new_last_sequence > kMaxAssignableSequenceNumber)
            return Status::InvalidArgument(
                "MANIFEST last sequence exceeds the 56-bit internal-key domain");
        if (new_last_sequence < last_sequence_)
            return Status::InvalidArgument("MANIFEST last sequence cannot regress");
        const uint64_t new_log_number = edit->HasLogNumber()
            ? edit->LogNumber() : log_number_;
        if (new_log_number < log_number_)
            return Status::InvalidArgument("MANIFEST log number cannot regress");
        const uint64_t new_reserved_end = edit->HasNextFileNumber()
            ? std::max(reserved_file_number_end_, edit->NextFileNumber())
            : reserved_file_number_end_;
        WalGenerationMap new_wal_generations;
        bool new_wal_tracking_enabled = wal_tracking_enabled_;
        uint64_t new_wal_legacy_max_generation = wal_legacy_max_generation_;
        try {
            new_wal_generations = wal_generations_;
            Status wal_metadata_status = ApplyWalMetadataEdits(*edit,
                &new_wal_generations, &new_wal_tracking_enabled,
                &new_wal_legacy_max_generation, new_log_number, new_reserved_end, false, false);
            if (!wal_metadata_status.ok()) return wal_metadata_status;
            if (fail_next_candidate_preparation_for_testing_.exchange(
                    false, std::memory_order_acq_rel))
                throw std::bad_alloc();
            new_version = std::make_shared<Version>(*current_);
            std::vector<bool> touched;
            const auto touch = [&touched](int level) {
                if (level < 0) return;
                if (static_cast<size_t>(level) >= touched.size())
                    touched.resize(static_cast<size_t>(level) + 1, false);
                touched[static_cast<size_t>(level)] = true;
            };
            for (const auto& df : edit->DeletedFiles()) {
                new_version->RemoveFileDeferred(df.first, df.second);
                touch(df.first);
            }
            for (size_t i = 0; i < edit->AddedFiles().size(); ++i) {
                const auto& af = edit->AddedFiles()[i];
                new_version->AddFileDeferred(af.level, af, readers[i]);
                touch(af.level);
            }
            for (size_t lv = 0; lv < touched.size(); ++lv) {
                if (touched[lv])
                    new_version->SortAndRefreshLayout(static_cast<int>(lv));
            }

            // 遥测挂接不落盘；仅在候选版本构建成功之后、
            // MANIFEST 提交之前执行。
            for (size_t i = 0; i < edit->AddedFiles().size(); ++i) {
                if (readers[i]) readers[i]->SetFilterTelemetry(filter_telemetry_);
            }
        }
        catch (const std::exception& e) {
            // 此时尚未向 MANIFEST 追加任何内容。保持旧 Version
            // 仍是权威状态，并返回不分配内存的错误以供重试。
            std::fprintf(stderr, "[VersionSet] candidate Version preparation failed: %s\n",
                e.what());
            return Status(Code::kIOError);
        }
        catch (...) {
            std::fprintf(stderr, "[VersionSet] candidate Version preparation failed\n");
            return Status(Code::kIOError);
        }

        Status st = AppendEditLocked(*edit);
        if (!st.ok()) return st;

        // Append+Sync 已提交成功。此后只发布预先构建好的状态。
        current_ = std::move(new_version);
        last_sequence_ = new_last_sequence;
        log_number_ = new_log_number;
        reserved_file_number_end_ = new_reserved_end;
        wal_generations_ = std::move(new_wal_generations);
        wal_tracking_enabled_ = new_wal_tracking_enabled;
        wal_legacy_max_generation_ = new_wal_legacy_max_generation;

        // 快照压缩是提交后尽力而为的维护操作。提交状态仍确定时，
        // 不得把已持久化的编辑报告为失败，否则调用方可能删除
        // MANIFEST 已经引用的 SST。
        try {
            st = MaybeCompactManifestLocked();
            if (!st.ok()) {
                std::fprintf(stderr,
                    "[VersionSet] MANIFEST snapshot failed after durable edit "
                    "(edit kept): %s\n", st.ToString().c_str());
                if (commit_state_uncertain_) return st;
            }
        }
        catch (const std::exception& e) {
            commit_state_uncertain_ = true;
            commit_state_uncertain_atomic_.store(true, std::memory_order_release);
            std::fprintf(stderr,
                "[VersionSet] exception during post-commit MANIFEST snapshot; "
                "reopen required: %s\n", e.what());
            return Status(Code::kIOError);
        }
        catch (...) {
            commit_state_uncertain_ = true;
            commit_state_uncertain_atomic_.store(true, std::memory_order_release);
            std::fprintf(stderr,
                "[VersionSet] unknown exception during post-commit MANIFEST "
                "snapshot; reopen required\n");
            return Status(Code::kIOError);
        }
        return Status::OK();
    }

    // ============================================================================
    // MaybeCompactManifestLocked：MANIFEST 只追加会无限增长，Recover 需要整文件
    // 读入并逐条解码，启动耗时随之线性上升。达到阈值就重写一份全量快照。
    // ============================================================================
    // 功能: 记录数或字节数任一达到阈值即触发 MANIFEST 截断（重写快照）。
    // 参数: 阈值来自 opt_（0 表示禁用该维度）。
    // 线程安全: 调用者已持 mu_，且必须在 current_ 更新之后调用。
    Status VersionSet::MaybeCompactManifestLocked() {
        // 分支: 两个阈值维度独立开关（0=禁用），任一命中即截断。
        const bool by_records = opt_.manifest_compaction_records != 0 &&
            manifest_records_ >= opt_.manifest_compaction_records;
        const bool by_bytes = opt_.manifest_compaction_bytes != 0 &&
            manifest_bytes_ >= opt_.manifest_compaction_bytes;
        if (!by_records && !by_bytes) return Status::OK();
        return WriteSnapshotLocked();
    }

    // ============================================================================
    // WriteSnapshotLocked：无锁实现，调用者已持有 mu_
    // ============================================================================
    // 功能: 把 current_ 的全量状态写成一份新 MANIFEST（单条快照记录），
    //   Sync 文件与目录后原子切换 CURRENT 指向新文件，再回收旧 MANIFEST。
    //   空库初始化（Recover）与运行期截断共用这条路径。
    // 原理: 关键: 崩溃安全靠顺序——新 MANIFEST 先完整落盘（Append+Sync+
    //   SyncDir），CURRENT 经 tmp+Rename 原子切换成功之后，才把内存里的
    //   追加句柄换成新文件。Rename 失败时 CURRENT 不变（可继续向旧 MANIFEST
    //   追加）；Rename 成功后 SyncDir 失败则置 commit_state_uncertain_ 并
    //   拒绝后续提交。任何时刻崩溃，CURRENT 要么指旧文件（新文件成孤儿被
    //   清理）要么指新文件（完整）。
    // 返回: OK 或 I/O 错误。线程安全: 调用者已持 mu_。
    // 注意: 快照必须含全部 AddFile（见下方 ★）；旧文件删除失败仅记日志。
    Status VersionSet::WriteSnapshotLocked() {
        auto fs = FileSystem::Default();

        const uint64_t previous_manifest = manifest_number_;  // 旧 MANIFEST 号（切换后回收）
        const bool had_manifest = static_cast<bool>(manifest_file_);  // 是否已有旧文件可删
        if (next_file_number_ == (std::numeric_limits<uint64_t>::max)())
            return Status::Corruption("file number space exhausted before MANIFEST snapshot");

        const uint64_t new_manifest_number = next_file_number_++;  // 新 MANIFEST 占用一个全局文件号
        std::string manifest_path = db_path_ + "/MANIFEST-" +
            std::to_string(new_manifest_number);
        std::unique_ptr<WritableFile> mf;
        // CreateFileDurable：临时名创建 + 原子 rename，Windows 下目录项落盘，
        //   保证 CURRENT 指向的新 MANIFEST 文件名掉电后仍存在（fresh 号不应
        //   已存在，否则 fail-closed）。
        Status st = fs->CreateFileDurable(manifest_path, &mf);
        if (!st.ok()) return st;

        // ★ 写 current_ 的全量状态，而不是只写一条空的元数据 edit。
        // 旧实现只写 LastSequence/LogNumber/NextFileNumber，不含任何 AddFile，
        // 因此只能用于空库；一旦在运行期调用就会把所有 SST 从元数据里抹掉。
        VersionEdit edit;
        edit.SetLastSequence(last_sequence_);
        edit.SetLogNumber(log_number_);
        edit.SetNextFileNumber(next_file_number_);
        if (wal_tracking_enabled_) {
            edit.EnableWalTracking(wal_legacy_max_generation_);
            for (const auto& [generation, state] : wal_generations_) {
                if (state.obsolete) continue;
                edit.AddWalGeneration(
                    VersionEdit::WalGenerationAction::kSnapshot,
                    generation, state.highest_segment);
                for (const auto& [segment, boundary] : state.durable_segments) {
                    if (boundary.has_durable_boundary)
                        edit.AddWalDurableBoundary(generation, segment,
                            boundary.durable_size, boundary.last_sequence);
                }
            }
        }
        // 循环: 双层遍历把当前版本全部存活文件登记为 AddFile——快照
        // 自足，回放这一条记录即可恢复完整层布局。
        for (size_t level = 0; level < current_->levels.size(); ++level) {
            for (const auto& f : current_->levels[level]) {
                // C3 末序号 + Q5 meta 范围随快照保留（旧文件 last_sequence==0
                // 不写 tag6，字节不变；含 meta 范围的 compaction 产物必有
                // last_sequence!=0，故 8 参重载覆盖 meta 范围透传）。
                if (f.last_sequence != 0)
                    edit.AddFile(static_cast<int>(level), f.number,
                        f.smallest_ikey, f.largest_ikey, f.file_size, f.last_sequence,
                        f.meta_smallest_user, f.meta_largest_user);
                else
                    edit.AddFile(static_cast<int>(level), f.number,
                        f.smallest_ikey, f.largest_ikey, f.file_size);
            }
        }
        std::string record;
        st = EncodeManifestRecord(edit, &record);
        if (!st.ok()) return st;

        // 关键: 持久化三步曲——写内容 → Sync 文件数据 → SyncDir 目录项，
        // 全成功后才允许切换 CURRENT（崩溃安全的前提）。
        st = mf->Append(Slice(record));
        if (!st.ok()) return st;
        st = mf->Sync();
        if (!st.ok()) return st;
        st = fs->SyncDir(db_path_);
        if (!st.ok()) return st;

        // CURRENT 持久化成功后才把追加句柄换到新文件。若先换再切换失败，
        // 后续提交会写进恢复时打不开的 MANIFEST，已确认的编辑全部丢失。
        st = SetCurrentFileLocked(new_manifest_number);
        if (!st.ok()) return st;  // Rename 失败时，旧 CURRENT 仍保持权威。

        // 内存状态切到新 MANIFEST；计数复位为 1 条快照记录。
        // record 已含长度头和 CRC，字节数就是已 Sync 的文件长度。
        manifest_file_ = std::move(mf);
        manifest_number_ = new_manifest_number;
        manifest_records_ = 1;
        manifest_bytes_ = record.size();
        reserved_file_number_end_ = next_file_number_;  // 快照已含新预留上界
        for (auto it = wal_generations_.begin(); it != wal_generations_.end();) {
            if (it->second.obsolete) it = wal_generations_.erase(it);
            else ++it;
        }

        // CURRENT 已指向新 MANIFEST，旧文件可以回收。删除失败不影响正确性
        // （MF-D1：Recover 的孤儿清理会回收 CURRENT 未指向的 MANIFEST），只记日志。
        // 分支: 仅在此前确有旧文件且号不同（非首次初始化）时尝试删除。
        if (had_manifest && previous_manifest != new_manifest_number) {
            Status del = fs->DeleteFile(db_path_ + "/MANIFEST-" +
                std::to_string(previous_manifest));
            if (!del.ok() && !del.IsNotFound()) {
                std::fprintf(stderr, "[VersionSet] remove old MANIFEST-%llu failed: %s\n",
                    (unsigned long long)previous_manifest, del.ToString().c_str());
            } else {
                // PL-D6: 删除后 SyncDir 固化目录项，防止掉电复活旧 MANIFEST。
                // 复活不破坏正确性（CURRENT 已指新文件，Recover 孤儿清理回收），
                // 失败仅记日志，与删除失败同口径。
                Status dir_sync = fs->SyncDir(db_path_);
                if (!dir_sync.ok())
                    std::fprintf(stderr, "[VersionSet] old MANIFEST directory sync failed: %s\n",
                        dir_sync.ToString().c_str());
            }
        }
        return Status::OK();
    }

    // ============================================================================
    // SetCurrentFileLocked：无锁实现，调用者已持有 mu_
    // ============================================================================
    // 功能: 原子更新 CURRENT 指针文件，内容为 "MANIFEST-<号>"。
    // 原理: 关键: 写 CURRENT.tmp → Sync → Rename 覆盖 CURRENT → SyncDir。
    //   Rename 在同一目录内是原子操作，崩溃后 CURRENT 要么完整旧内容
    //   要么完整新内容，绝不会是半写文件名（直接覆写 CURRENT 无此保证）。
    // 参数: manifest_number 目标 MANIFEST 的文件号。
    // 返回: OK 或 I/O 错误。线程安全: 调用者已持 mu_。
    Status VersionSet::SetCurrentFileLocked(uint64_t manifest_number) {
        auto fs = FileSystem::Default();

        std::string tmp = db_path_ + "/CURRENT.tmp";
        std::string dst = db_path_ + "/CURRENT";
        std::string name = "MANIFEST-" + std::to_string(manifest_number);

        std::unique_ptr<WritableFile> f;
        Status st = fs->NewWritableFile(tmp, &f);
        if (!st.ok()) return st;
        st = f->Append(Slice(name));
        if (!st.ok()) return st;
        st = f->Sync();
        if (!st.ok()) return st;
        f.reset();  // Windows 上打开中的文件无法改名，必须先关闭句柄。

        // Rename 失败时 CURRENT 保持不变；旧 MANIFEST 仍是
        // 权威文件，后续编辑可以安全地继续向它追加。
        st = fs->RenameFile(tmp, dst);
        if (!st.ok()) return st;

        // Rename 成功后，CURRENT 可能已指向新 MANIFEST。若随后的目录
        // Sync 失败，崩溃后任一文件名都可能保留，因此调用方必须
        // 停止后续提交并重新打开数据库，以确定持久化状态。
        st = fs->SyncDir(db_path_);
        if (!st.ok()) {
            commit_state_uncertain_ = true;
            commit_state_uncertain_atomic_.store(true, std::memory_order_release);
        }
        return st;
    }

    // 功能: 把一条 edit 编码为 v2 记录追加进 MANIFEST 并 Sync，成功后
    //       累计记录数/字节数（截断阈值依据）。
    // 原理: 关键: Append 或 Sync 任一失败即置 commit_state_uncertain_
    //   （含原子镜像，release 写供写路径 Fast 无锁读）——日志可能写了
    //   一半，磁盘状态不可信，此后拒绝一切提交与取号，必须重开库回放。
    //   标志单向 false→true，永不回退。
    // 返回: OK / IOError。线程安全: 调用者已持 mu_。
    Status VersionSet::AppendEditLocked(const VersionEdit& edit) {
        if (!manifest_file_) return Status::IOError("MANIFEST not open");

        // 编码只涉及内存：若编码失败，尚未尝试写入任何 MANIFEST 字节，
        // 当前提交状态仍然可信。
        std::string record;
        Status st;
        try {
            st = EncodeManifestRecord(edit, &record);
        }
        catch (...) {
            return Status(Code::kIOError);
        }
        if (!st.ok()) return st;

        const auto mark_uncertain = [this] {
            commit_state_uncertain_ = true;
            commit_state_uncertain_atomic_.store(true, std::memory_order_release);
        };

        // 一旦进入 Append，异常可能意味着只写入了部分内容。
        // 抛出的异常和返回的 I/O 错误都按状态不确定处理；
        // 在恢复流程检查完日志之前，绝不再追加任何 edit。
        try {
            st = manifest_file_->Append(Slice(record));
        }
        catch (...) {
            mark_uncertain();
            return Status(Code::kIOError);
        }
        if (!st.ok()) {
            mark_uncertain();
            return st;
        }

        try {
            st = manifest_file_->Sync();
        }
        catch (...) {
            mark_uncertain();
            return Status(Code::kIOError);
        }
        if (!st.ok()) {
            mark_uncertain();
            return st;
        }

        ++manifest_records_;
        // record 已含长度头和 CRC。这里记的是已 Sync 的文件长度，供恢复锚点
        // 和截断阈值使用；再加 8 会把活库误判成“MANIFEST 短于已提交长度”。
        manifest_bytes_ += record.size();
        return Status::OK();
    }

    // 功能: 分配下一个全局唯一文件号（SST/MANIFEST/WAL 共用同一号空间）。
    // 原理: 批量预留——号池 [next, reserved_end) 耗尽时，一次 MANIFEST
    //   追加把上界推进 kReservationSize 个号，此后多次取号零元数据 I/O，
    //   摊薄每次 flush/compaction 的提交成本。崩溃后 Recover 取「日志
    //   预留上界」与「目录最大号+1」的较大者，保证不重发已用号。
    // 参数: number 出参，写入分配到的文件号。
    // 返回: OK / InvalidArgument（空指针）/ IOError（commit 不确定）/
    //   Corruption（号空间耗尽或预留溢出）。
    // 线程安全: 内部持 mu_；flush 与 compaction 可并发取号。
    Status VersionSet::NewFileNumber(uint64_t* number) {
        if (!number) return Status::InvalidArgument("null file number output");
        std::lock_guard lk(mu_);
        // 分支: 日志状态不确定时禁止取号（新文件可能撞上崩溃前的旧号）。
        if (commit_state_uncertain_)
            return Status::IOError("MANIFEST commit state is uncertain; reopen database");
        if (next_file_number_ == (std::numeric_limits<uint64_t>::max)())
            return Status::Corruption("file number space exhausted");
        // 分支: 预留号池耗尽 → 先占住本次号码，再持久化后续预留区间。
        // 必须在 LogAndApplyLocked 前递增 next_file_number_：该提交可能触发
        // MANIFEST 快照，而快照本身也要分配文件号。若等提交返回后才递增，
        // 快照会抢走当前尚未返回的号码，随后 WAL generation 事件就会落在
        // reserved_file_number_end_ 之外。
        if (next_file_number_ >= reserved_file_number_end_) {
            const uint64_t allocated = next_file_number_++;
            const uint64_t kReservationSize =
                opt_.file_number_reservation_size == 0 ? 1
                : opt_.file_number_reservation_size;
            const uint64_t max_number =
                (std::numeric_limits<uint64_t>::max)();
            // 留出当前已占号码及潜在快照号码；逼近上限时将预留上界钳在 max。
            const uint64_t new_reserved_end =
                next_file_number_ > max_number - kReservationSize
                ? max_number : next_file_number_ + kReservationSize;
            VersionEdit reservation;
            reservation.SetNextFileNumber(new_reserved_end);
            Status st = LogAndApplyLocked(&reservation, {});
            if (!st.ok()) return st;
            *number = allocated;
            return Status::OK();
        }
        *number = next_file_number_++;
        return Status::OK();
    }

    // 功能: 查询 MANIFEST 提交状态是否不确定（加锁版；热路径用 Fast 原子版）。
    // 线程安全: 内部持 mu_。
    bool VersionSet::CommitStateUncertain() const {
        std::lock_guard lk(mu_);
        return commit_state_uncertain_;
    }

    // 功能: 取当前版本快照（shared_ptr 共享所有权）。
    // 原理: 仅取指针瞬间持 mu_；返回后 Version 不可变，读者全程无锁，
    //   写侧换版不影响在途读者（旧版本靠引用存活）。
    // 线程安全: 内部持 mu_，可并发。
    std::shared_ptr<const Version> VersionSet::Current() const {
        std::lock_guard lk(mu_);
        return current_;
    }

    // 已提交最大序列号 / 当前 WAL 文件号（持 mu_ 读，简单 getter）。
    uint64_t VersionSet::LastSequence() const { std::lock_guard lk(mu_); return last_sequence_; }
    uint64_t VersionSet::LogNumber() const { std::lock_guard lk(mu_); return log_number_; }
    bool VersionSet::WalTrackingEnabled() const {
        std::lock_guard lk(mu_);
        return wal_tracking_enabled_;
    }
    uint64_t VersionSet::WalLegacyMaxGeneration() const {
        std::lock_guard lk(mu_);
        return wal_legacy_max_generation_;
    }
    VersionSet::WalGenerationMap VersionSet::WalGenerations() const {
        std::lock_guard lk(mu_);
        return wal_generations_;
    }

    VersionSet::RecoveryAnchor VersionSet::GetRecoveryAnchor() const {
        std::lock_guard lk(mu_);
        RecoveryAnchor anchor;
        anchor.manifest_number = manifest_number_;
        anchor.manifest_bytes = manifest_bytes_;
        anchor.last_sequence = last_sequence_;
        anchor.log_number = log_number_;
        anchor.wal_tracking_enabled = wal_tracking_enabled_;
        anchor.wal_legacy_max_generation = wal_legacy_max_generation_;
        anchor.wal_generations = wal_generations_;
        return anchor;
    }

    // ============================================================================
    // SnapshotForCheckpoint：B.4 检查点元数据一致性复制
    // ============================================================================
    // 功能: 把 MANIFEST 整文件字节复制进检查点目录（保持同名），原子写入
    //   CURRENT，并在同一 mu_ 临界区输出存活 SST、tracking 状态及非 obsolete
    //   generation/high-water 清单，供 DB 创建完整的空 WAL 段集合。
    // 原理: 全程持 mu_——与 LogAndApply 的追加、MaybeCompactManifest 的
    //   截断切换（WriteSnapshotLocked 删旧 MANIFEST）串行，复制窗口内
    //   manifest_number_ 与文件内容恒定，不会拷到半写记录或已回收文件。
    //   整文件复制保留全部历史记录：检查点重开走与主库完全相同的 Recover
    //   路径（含 CRC 校验与折叠回放），磁盘格式零变化。
    // 注意: 只复制元数据；SST 硬链接/复制与空 WAL 占位由 DB::CreateCheckpoint
    //   完成（调用方持 compaction_mu_/flush_mu_ 保护 SST 生存期）。
    Status VersionSet::SnapshotForCheckpoint(const std::string& dir,
        std::vector<uint64_t>* live_files, uint64_t* log_number,
        bool* wal_tracking_enabled,
        std::vector<std::pair<uint64_t, uint32_t>>* wal_segments) {
        if (!live_files || !log_number || !wal_tracking_enabled || !wal_segments)
            return Status::InvalidArgument("null checkpoint output");
        std::lock_guard lk(mu_);
        auto fs = FileSystem::Default();

        // 1) 收集当前版本全部存活 SST 文件号（双层遍历所有层）。
        live_files->clear();
        for (const auto& level : current_->levels)
            for (const auto& f : level)
                live_files->push_back(f.number);
        *log_number = log_number_;
        *wal_tracking_enabled = wal_tracking_enabled_;
        wal_segments->clear();
        if (wal_tracking_enabled_) {
            for (const auto& [generation, state] : wal_generations_) {
                if (!state.obsolete)
                    wal_segments->emplace_back(generation, state.highest_segment);
            }
        }

        // 2) 整文件读 MANIFEST（长度上界防 32 位截断，与 Recover 同口径）。
        const std::string manifest_name = "MANIFEST-" + std::to_string(manifest_number_);
        std::unique_ptr<RandomAccessFile> mrf;
        Status st = fs->NewRandomAccessFile(db_path_ + "/" + manifest_name, &mrf);
        if (!st.ok()) return st;
        const uint64_t manifest_size = mrf->Size();
        if (manifest_size == 0 || manifest_size > (std::numeric_limits<size_t>::max)())
            return Status::Corruption("invalid MANIFEST size for checkpoint");
        std::string data(static_cast<size_t>(manifest_size), '\0');
        Slice result;
        st = mrf->Read(0, manifest_size, &result, data.data());
        if (!st.ok()) return st;
        if (result.size() != manifest_size)
            return Status::IOError("short read from MANIFEST for checkpoint");

        // 3) 写检查点 MANIFEST（同名同字节）→ Sync → SyncDir。
        std::unique_ptr<WritableFile> mf;
        st = fs->NewWritableFile(dir + "/" + manifest_name, &mf);
        if (!st.ok()) return st;
        st = mf->Append(Slice(data));
        if (!st.ok()) return st;
        st = mf->Sync();
        if (!st.ok()) return st;
        st = fs->SyncDir(dir);
        if (!st.ok()) return st;

        // 4) CURRENT 原子写入（仿 SetCurrentFileLocked）：tmp → Sync → 关句柄
        //    → Rename → SyncDir。Windows 上打开中的文件无法改名，必须先 reset。
        std::unique_ptr<WritableFile> cf;
        st = fs->NewWritableFile(dir + "/CURRENT.tmp", &cf);
        if (!st.ok()) return st;
        st = cf->Append(Slice(manifest_name));
        if (!st.ok()) return st;
        st = cf->Sync();
        if (!st.ok()) return st;
        cf.reset();
        st = fs->RenameFile(dir + "/CURRENT.tmp", dir + "/CURRENT");
        if (!st.ok()) return st;
        return fs->SyncDir(dir);
    }

} // namespace lsm
