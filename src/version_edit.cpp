// ============================================================================
// 文件: src/version_edit.cpp
// 模块: 版本变更日志记录编解码（VersionEdit / MANIFEST 记录格式）
// 职责: 实现 VersionEdit 的 Encode/Decode——MANIFEST 的记录载荷格式。
//   版本提交时 Encode 后经 version_set.cpp EncodeManifestRecord 包上
//   「长度+CRC」头追加落盘；重启时 Recover 逐条 Decode 回放恢复 VersionSet。
//
// 设计要点（磁盘格式，禁止改动，有逐字节回归守护）:
//   - 记录载荷 = tag(u32 小端) + 字段载荷 的平铺序列，仅写已设置字段：
//     tag 1 = LastSequence(u64)   tag 2 = LogNumber(u64)
//     tag 5 = NextFileNumber(u64)
//     tag 3 = DeletedFiles: u32 条数 + 每条 (u32 level, u64 file_number)
//     tag 4 = AddedFiles:   u32 条数 + 每条 (u32 level, u64 file_number,
//             u64 file_size, 长度前缀串 smallest_ikey, 长度前缀串 largest_ikey)
//     tag 7 = WAL generation 事件：(u64 generation, u8 action, u32 segment)；
//     tag 8 = WAL durable boundary：(u64 generation, u32 segment, u64 size, u64 seq)。
//     tag 9 = WAL tracking schema marker (u32 version + v2 u64 legacy_max_generation；v1 兼容按 0)。
//     tag 6 = FileLastSequence：C3 新增，可选，位于 tag4 列表之后，
//             每条 = u32 文件下标 + u64 末序号，按下标回填对应文件；
//             旧记录无此 tag（has=false）。
//     tag 10 = FileMetaRange：Q5 新增，可选，位于 tag4 列表之后，
//             每条 = u32 文件下标 + 两个 user-key 串（meta 区覆盖范围）；
//             仅 meta 范围非空时写出，用于数据/元数据范围分离。
//   - 定长整数按本机字节序 memcpy（目标平台 x86/ARM 均小端）；字符串为
//     u32 长度前缀 + 原始字节。tag 编号 1/2/5/3/4 是历史格式，禁止重排。
//   - has_* 标志区分「未设置」与「设置为 0」：回放只覆盖记录里出现的字段，
//     未出现的字段保留上一条记录的值（MANIFEST 是增量日志）。
//   - Decode 遇未知 tag / 截断 / 越界立即返回 false，拒绝半写记录；
//     外层还有 v2 CRC 校验（version_set.cpp）双重防护。
// 性能相关: 仅在版本提交/启动恢复时编解码，不在读写热路径上。
// 注意事项: 本类无内部锁，作为局部对象在提交/恢复线程内使用。
// ============================================================================
#include "lsm/version_edit.h"
#include <cstring>
#include <limits>

namespace lsm {

namespace {
// —— MANIFEST 载荷原语（磁盘格式，禁止改动，有逐字节回归守护）——
// 功能: 追加 8/4 字节定长整数（本机字节序，小端平台即小端格式）。
void PutU64(std::string& s, uint64_t v) { s.append(reinterpret_cast<const char*>(&v), 8); }
void PutU32(std::string& s, uint32_t v) { s.append(reinterpret_cast<const char*>(&v), 4); }
// 功能: 追加长度前缀字符串：u32 长度 + 原始字节（ikey 编解码用）。
void PutStr(std::string& s, const std::string& str) {
    PutU32(s, static_cast<uint32_t>(str.size()));
    s.append(str);
}
// 功能: 从游标 p 读 8 字节整数并前移；分支: 剩余不足 8 字节 → false（截断），
//       p/输出值不动，调用者必须提前返回。lim 为记录末尾（不含）。
bool GetU64(const char*& p, const char* lim, uint64_t& v) {
    if (static_cast<size_t>(lim - p) < 8) return false;
    std::memcpy(&v, p, 8); p += 8; return true;
}
// 功能: 读 4 字节整数并前移游标；不足 4 字节返回 false。
bool GetU32(const char*& p, const char* lim, uint32_t& v) {
    if (static_cast<size_t>(lim - p) < 4) return false;
    std::memcpy(&v, p, 4); p += 4; return true;
}
// 功能: 读长度前缀字符串；分支: 长度头截断或长度超出剩余空间 → false
//       （损坏长度在此拦截，避免越界读）。
bool GetStr(const char*& p, const char* lim, std::string& s) {
    uint32_t n;
    if (!GetU32(p, lim, n)) return false;
    if (static_cast<size_t>(lim - p) < static_cast<size_t>(n)) return false;
    s.assign(p, n); p += n; return true;
}
} // namespace

// 功能: 序列化为 MANIFEST 记录载荷：按固定顺序写出已设置的字段
//       （tag+载荷平铺；磁盘格式，禁止改动，有逐字节回归守护）。
// 原理: 只写 has_* 为真/非空的字段，保持记录紧凑；tag 编号 1/2/5/3/4
//   为历史磁盘格式（魔数来源：本格式定义，Decode 按同一编号解析），
//   顺序固定保证同内容编码可复现，供逐字节比对守护。
// 返回: 编码字节串（可能为空——全字段未设置时）。
// 线程安全: const 只读，无共享可变状态，可并发。
std::string VersionEdit::Encode() const {
    std::string out;
    // 分支: 各可选字段仅在已设置时写出（has_* 区分「未设置」与「值为 0」）。
    if (has_last_sequence_) { PutU32(out, 1); PutU64(out, last_sequence_); }
    if (has_log_number_)    { PutU32(out, 2); PutU64(out, log_number_); }
    if (has_next_file_number_) { PutU32(out, 5); PutU64(out, next_file_number_); }

    // 分支: 有删除文件时写 tag 3 + 条数 + 逐条 (level, file_number)。
    if (!deleted_files_.empty()) {
        PutU32(out, 3);
        PutU32(out, static_cast<uint32_t>(deleted_files_.size()));
        // 循环: 逐条落盘删除项；条数即上界，与 Decode 的计数循环对称。
        for (auto& [lvl, num] : deleted_files_) {
            PutU32(out, static_cast<uint32_t>(lvl));
            PutU64(out, num);
        }
    }
    // 分支: 有新增文件时写 tag 4 + 条数 + 逐条完整元数据（含 ikey 区间）。
    if (!added_files_.empty()) {
        PutU32(out, 4);
        PutU32(out, static_cast<uint32_t>(added_files_.size()));
        // 循环: 逐条落盘新增 SST 元数据；回放端据此恢复层布局与 key 区间。
        for (auto& f : added_files_) {
            PutU32(out, static_cast<uint32_t>(f.level));
            PutU64(out, f.file_number);
            PutU64(out, f.file_size);
            PutStr(out, f.smallest_ikey);
            PutStr(out, f.largest_ikey);
        }
        // C3 tag6：每文件末序号（可选），统一放在 tag4 列表之后，每条
        // 携带文件下标（u32）+ 末序号（u64），自描述、无回放歧义——
        // 部分文件携带/缺失时也能精确对位。不能夹在文件条目中间——
        // tag4 按条数一次读满，夹带会被误当文件条目解析。未携带时不写，
        // 旧编码逐字节不变；旧版解码器遇 tag6 判损坏——格式升级单向。
        for (size_t i = 0; i < added_files_.size(); ++i) {
            const auto& f = added_files_[i];
            if (f.has_last_sequence) {
                PutU32(out, 6);
                PutU32(out, static_cast<uint32_t>(i));
                PutU64(out, f.last_sequence);
            }
        }
        // Q5 tag10：每文件 meta 范围（可选），紧邻 tag6 之后，每条 = 文件下标
        // （u32）+ 两个 user-key 串（长度前缀）。仅在 meta 范围非空时写出，
        // 与 tag6 同「自描述按下标对位」，普通数据文件不写、旧编码逐字节不变。
        for (size_t i = 0; i < added_files_.size(); ++i) {
            const auto& f = added_files_[i];
            if (!f.meta_smallest_user.empty() || !f.meta_largest_user.empty()) {
                PutU32(out, 10);
                PutU32(out, static_cast<uint32_t>(i));
                PutStr(out, f.meta_smallest_user);
                PutStr(out, f.meta_largest_user);
            }
        }
    }
    // tag7: WAL generation 生命周期事件（可在一条 VersionEdit 中重复）。
    for (const auto& event : wal_generation_edits_) {
        PutU32(out, 7);
        PutU64(out, event.generation);
        out.push_back(static_cast<char>(event.action));
        PutU32(out, event.segment);
    }
    // tag8: 每个 WAL segment 的单调 durable boundary（可重复）。
    for (const auto& boundary : wal_durable_boundaries_) {
        PutU32(out, 8);
        PutU64(out, boundary.generation);
        PutU32(out, boundary.segment);
        PutU64(out, boundary.durable_size);
        PutU64(out, boundary.last_sequence);
    }
    if (has_wal_tracking_marker_) {
        PutU32(out, 9);
        PutU32(out, 2);  // schema v2 新增显式的 legacy generation 截止值
        PutU64(out, wal_legacy_max_generation_);
    }
    return out;
}

// 功能: 从一条记录载荷解码并整体替换本对象内容（先清空再填充）。
// 原理: 游标 p 顺序消费 tag(u32)+载荷；每个 Get* 原语自带边界校验，
//   截断/越界立即失败，绝不越界读。结尾要求 p==lim——尾部残留不足
//   一个 tag 的零头字节也算损坏（拒绝半写记录）。
// 参数: data/size 单条记录的载荷（外层已剥掉长度/CRC 头并校验 CRC）。
// 返回: true 成功；false=未知 tag/截断/越界（损坏），此时对象内容不可用。
// 线程安全: 仅恢复/提交线程内单线程调用。
// 注意: tag 编号是磁盘格式（来源见文件头），禁止改动；未知 tag 不做
//   前向兼容跳过，直接判损坏——本引擎无版本协商机制。
bool VersionEdit::Decode(const char* data, size_t size) {
    if (!data && size != 0) return false;
    static const char kEmpty = 0;
    if (!data) data = &kEmpty;   // 避免对空载荷做空指针算术。
    const char* p = data;        // 解码游标（记录内当前字节位置）
    const char* lim = data + size;  // 记录末尾（不含），所有读取的上界
    *this = VersionEdit{};       // 清空旧内容，保证解码结果只来自本条记录
    bool seen_last_sequence = false;
    bool seen_log_number = false;
    bool seen_next_file_number = false;
    bool seen_deleted_files = false;
    bool seen_added_files = false;

    // 循环: 逐个消费 tag+载荷；终止条件：剩余不足 4 字节（tag 头）即停，
    // 每轮按 tag 分派解析一个字段。
    while (static_cast<size_t>(lim - p) >= 4) {
        uint32_t tag;
        std::memcpy(&tag, p, 4); p += 4;
        // 分支: tag 1/2/5 为定长 u64 元数据字段；读到即置 has_* 标志。
        if (tag == 1) {
            if (seen_last_sequence || !GetU64(p, lim, last_sequence_)) return false;
            seen_last_sequence = true;
            has_last_sequence_ = true;
        } else if (tag == 2) {
            if (seen_log_number || !GetU64(p, lim, log_number_)) return false;
            seen_log_number = true;
            has_log_number_ = true;
        } else if (tag == 5) {
            if (seen_next_file_number || !GetU64(p, lim, next_file_number_)) return false;
            seen_next_file_number = true;
            has_next_file_number_ = true;
        } else if (tag == 3) {
            // 每个列表 tag 只输出一次；重复出现属于格式错误，
            // 而不是编码有歧义的隐式追加操作。
            if (seen_deleted_files) return false;
            seen_deleted_files = true;
            // 分支: tag 3 删除文件列表——u32 条数 + 逐条 (level, number)。
            uint32_t n;
            if (!GetU32(p, lim, n)) return false;
            // 循环: 读满 n 条或中途截断失败；n 来自磁盘，越界由 Get* 拦截。
            for (uint32_t i = 0; i < n; ++i) {
                uint32_t lvl; uint64_t num;
                if (!GetU32(p, lim, lvl) || !GetU64(p, lim, num)) return false;
                if (lvl > static_cast<uint32_t>((std::numeric_limits<int>::max)()))
                    return false;
                deleted_files_.push_back({static_cast<int>(lvl), num});
            }
        } else if (tag == 4) {
            if (seen_added_files) return false;
            seen_added_files = true;
            // 分支: tag 4 新增文件列表——逐条恢复完整 SST 元数据。
            uint32_t n;
            if (!GetU32(p, lim, n)) return false;
            // 循环: 读满 n 条；任一字段截断立即失败，不留半条元数据。
            for (uint32_t i = 0; i < n; ++i) {
                FileMeta f;
                uint32_t lvl;
                if (!GetU32(p, lim, lvl)) return false;
                if (lvl > static_cast<uint32_t>((std::numeric_limits<int>::max)()))
                    return false;
                f.level = static_cast<int>(lvl);
                if (!GetU64(p, lim, f.file_number)) return false;
                if (!GetU64(p, lim, f.file_size)) return false;
                if (!GetStr(p, lim, f.smallest_ikey)) return false;
                if (!GetStr(p, lim, f.largest_ikey)) return false;
                added_files_.push_back(std::move(f));
            }
        } else if (tag == 6) {
            // C3 tag6 只有在唯一的 tag4 文件列表之后才有意义。
            if (!seen_added_files) return false;
            // C3 tag6：每文件末序号，位于 tag4 列表之后；每条携带文件
            // 下标（u32）+ 末序号（u64），按下标精确回填。下标越界或
            // 重复登记 → 判损坏（格式自洽守护）。
            uint32_t idx;
            uint64_t seq;
            if (!GetU32(p, lim, idx) || !GetU64(p, lim, seq)) return false;
            if (idx >= added_files_.size()) return false;
            if (added_files_[idx].has_last_sequence) return false;
            added_files_[idx].last_sequence = seq;
            added_files_[idx].has_last_sequence = true;
        } else if (tag == 10) {
            // Q5 tag10：meta 范围，位于 tag4 列表之后；每条 = 文件下标（u32）
            // + 两个 user-key 串。下标越界或重复登记 → 判损坏。
            if (!seen_added_files) return false;
            uint32_t idx;
            if (!GetU32(p, lim, idx)) return false;
            if (idx >= added_files_.size()) return false;
            if (!added_files_[idx].meta_smallest_user.empty() ||
                !added_files_[idx].meta_largest_user.empty())
                return false;
            if (!GetStr(p, lim, added_files_[idx].meta_smallest_user)) return false;
            if (!GetStr(p, lim, added_files_[idx].meta_largest_user)) return false;
        } else if (tag == 7) {
            uint64_t generation = 0;
            uint32_t segment = 0;
            if (static_cast<size_t>(lim - p) < 8 + 1 + 4) return false;
            if (!GetU64(p, lim, generation) || generation == 0) return false;
            const uint8_t action = static_cast<uint8_t>(*p++);
            if (action < static_cast<uint8_t>(WalGenerationAction::kCreate) ||
                action > static_cast<uint8_t>(WalGenerationAction::kSnapshot))
                return false;
            if (!GetU32(p, lim, segment)) return false;
            const auto typed_action = static_cast<WalGenerationAction>(action);
            if ((typed_action == WalGenerationAction::kCreate && segment != 0) ||
                (typed_action == WalGenerationAction::kObsolete && segment != 0) ||
                (typed_action == WalGenerationAction::kPublishSegment && segment == 0))
                return false;
            wal_generation_edits_.push_back({generation, segment, typed_action});
        } else if (tag == 8) {
            WalDurableBoundary boundary;
            if (!GetU64(p, lim, boundary.generation) ||
                !GetU32(p, lim, boundary.segment) ||
                !GetU64(p, lim, boundary.durable_size) ||
                !GetU64(p, lim, boundary.last_sequence) ||
                boundary.generation == 0)
                return false;
            wal_durable_boundaries_.push_back(boundary);
        } else if (tag == 9) {
            uint32_t version = 0;
            if (has_wal_tracking_marker_ || !GetU32(p, lim, version))
                return false;
            if (version == 1) {
                // 早期分支内 schema：没有 legacy 截止值，因此按 0 处理。
                wal_legacy_max_generation_ = 0;
            }
            else if (version == 2) {
                if (!GetU64(p, lim, wal_legacy_max_generation_)) return false;
            }
            else {
                return false;
            }
            has_wal_tracking_marker_ = true;
        } else {
            // 分支: 未知 tag → 判损坏（无前向兼容跳过机制）。
            return false;
        }
    }
    // 关键: 必须恰好消费完全部字节；有零头 = 截断的半写记录，拒绝。
    return p == lim;
}

} // namespace lsm
