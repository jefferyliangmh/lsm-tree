// ============================================================================
// 文件: include/lsm/version_edit.h
// 模块: 版本变更日志记录（VersionEdit）
// 职责: 描述一次原子版本变更（新增/删除 SST、更新序列号/WAL 号/文件号），
//   是 MANIFEST 的记录单元：提交时 Encode 追加落盘，重启时 Decode 逐条回放。
//
// 设计要点:
//   - 可选字段用 has_* 标志区分「未设置」与「设置为 0」，回放时只覆盖出现的字段。
//   - 编码为 tag(u32) + 载荷 的平铺序列：1=LastSequence 2=LogNumber
//     5=NextFileNumber 3=DeletedFiles 4=AddedFiles；7=WAL generation 事件；8=WAL durable boundary；9=WAL tracking schema marker v2（含 legacy cutoff）。
//   - MANIFEST 回放语义：AddFile 登记一个尚未 live 的文件号（重复登记同一
//     live 号被拒绝，不覆盖）；DeleteFile 剔除已存在的文件号（删除不存在的
//     号被拒绝）；最终折叠出有效文件集。
// 性能相关: 记录只在版本提交/恢复时编解码，不在读写热路径上。
// 注意事项: tag 编号与字段编码是磁盘格式，禁止改动（有逐字节回归守护）；
//   Decode 遇未知 tag 或截断立即失败（拒绝半写记录）。
//   本类无内部锁：作为局部对象在提交线程内构建/解码，不跨线程共享。
// ============================================================================
#pragma once
#include <cstdint>
#include <string>
#include <vector>
#include "lsm/internal_key.h"

namespace lsm {

// 一次版本变更的记录单元；仅提交/恢复线程内单线程使用，无内部锁。
class VersionEdit {
public:
    // 设置已提交最大序列号（并标记字段存在，Encode 时才会写出）。
    void SetLastSequence(uint64_t seq) { last_sequence_ = seq; has_last_sequence_ = true; }
    bool HasLastSequence() const { return has_last_sequence_; }   // 本记录是否携带该字段
    uint64_t LastSequence() const { return last_sequence_; }      // 序列号（未设置时为 0）

    // 设置当前 WAL 文件号（rotate 后提交，重启据此定位需回放的 WAL）。
    void SetLogNumber(uint64_t num) { log_number_ = num; has_log_number_ = true; }
    bool HasLogNumber() const { return has_log_number_; }
    uint64_t LogNumber() const { return log_number_; }

    // 设置文件号预留上界（批量预留持久化，防止崩溃后重发已用文件号）。
    void SetNextFileNumber(uint64_t num) { next_file_number_ = num; has_next_file_number_ = true; }
    bool HasNextFileNumber() const { return has_next_file_number_; }
    uint64_t NextFileNumber() const { return next_file_number_; }

    // 新增 SST 的元数据（与 Version::FileMeta 对应，但不含 reader 句柄）。
    struct FileMeta {
        int level;                    // 目标层号
        uint64_t file_number;         // 文件号（全库唯一）
        std::string smallest_ikey;    // 最小内部键（含 tag）
        std::string largest_ikey;     // 最大内部键
        uint64_t file_size = 0;       // 文件字节数
        // C3 tag6：文件内最大序列号（0=未记录，旧格式文件）。
        // 供 L0「最老 N 个」选取按数据年龄排序；不参与读路径正确性。
        uint64_t last_sequence = 0;
        bool has_last_sequence = false;  // 是否携带 tag6（旧记录回放为 false）
        // Q5 数据/元数据范围分离：meta 区（range tombstone/merge operand）的
        // user-key 覆盖范围。smallest_ikey/largest_ikey 仍是「数据范围」（用于
        // 读路径二分与层 disjoint 判定）；meta 范围单独持久化（tag10），仅供
        // compaction 的 Overlapping 选文件时并入有效区间——防止宽 range tombstone
        // 跨出数据范围后被漏选、已删除键复活。空串=无独立 meta 范围（普通数据文件）。
        std::string meta_smallest_user;
        std::string meta_largest_user;
    };

    // 功能: 登记一张新增 SST（flush/compaction 产物）。仅构建线程调用。
    // 不带 last_sequence 的重载保持旧编码字节（无 tag6），逐字节守护不变。
    void AddFile(int level, uint64_t file_number,
                 const std::string& smallest, const std::string& largest,
                 uint64_t file_size) {
        added_files_.push_back({level, file_number, smallest, largest, file_size, 0, false, {}, {}});
    }
    // C3: 携带每文件末序号的登记（编码追加 tag6）。
    void AddFile(int level, uint64_t file_number,
                 const std::string& smallest, const std::string& largest,
                 uint64_t file_size, uint64_t last_sequence) {
        FileMeta f{level, file_number, smallest, largest, file_size, 0, false, {}, {}};
        f.last_sequence = last_sequence;
        f.has_last_sequence = true;
        added_files_.push_back(std::move(f));
    }
    // Q5: 携带末序号 + meta 范围（编码追加 tag6 + tag10）。
    void AddFile(int level, uint64_t file_number,
                 const std::string& smallest, const std::string& largest,
                 uint64_t file_size, uint64_t last_sequence,
                 const std::string& meta_smallest_user,
                 const std::string& meta_largest_user) {
        FileMeta f{level, file_number, smallest, largest, file_size, 0, false, {}, {}};
        f.last_sequence = last_sequence;
        f.has_last_sequence = true;
        f.meta_smallest_user = meta_smallest_user;
        f.meta_largest_user = meta_largest_user;
        added_files_.push_back(std::move(f));
    }
    // 功能: 登记一张待删除 SST（compaction 输入）；回放时从有效集合剔除。
    void DeleteFile(int level, uint64_t file_number) {
        deleted_files_.push_back({level, file_number});
    }

    const std::vector<FileMeta>& AddedFiles()   const { return added_files_; }    // 新增列表（只读）
    const std::vector<std::pair<int, uint64_t>>& DeletedFiles() const { return deleted_files_; }  // 删除列表 (层,号)

    // WAL tracking 是 MANIFEST 的追加字段；既有 tag 1..6 的编码保持不变。
    // tag7: generation 生命周期/segment 高水位事件；tag8: 每段强同步边界。
    enum class WalGenerationAction : uint8_t {
        kCreate = 1,          // generation 建立，segment 0 已持久化并可发布
        kPublishSegment = 2,  // 追加发布下一个连续 segment
        kObsolete = 3,        // replay floor 已推进，该 generation 不再参与恢复
        kSnapshot = 4,        // MANIFEST 快照中一次性声明 generation 的最高 segment
    };
    struct WalGenerationEdit {
        uint64_t generation = 0;
        uint32_t segment = 0;  // create=0；publish=新高水位；obsolete=0
        WalGenerationAction action = WalGenerationAction::kCreate;
    };
    struct WalDurableBoundary {
        uint64_t generation = 0;
        uint32_t segment = 0;
        uint64_t durable_size = 0;  // 文件中已由 WAL Sync 确认的字节长度
        uint64_t last_sequence = 0; // durable_size>0 时必须为范围内最后一条真实记录序号
    };

    void AddWalGeneration(WalGenerationAction action, uint64_t generation,
        uint32_t segment = 0) {
        wal_generation_edits_.push_back({generation, segment, action});
    }
    void AddWalDurableBoundary(uint64_t generation, uint32_t segment,
        uint64_t durable_size, uint64_t last_sequence) {
        wal_durable_boundaries_.push_back(
            {generation, segment, durable_size, last_sequence});
    }
    const std::vector<WalGenerationEdit>& WalGenerationEdits() const {
        return wal_generation_edits_;
    }
    const std::vector<WalDurableBoundary>& WalDurableBoundaries() const {
        return wal_durable_boundaries_;
    }
    void EnableWalTracking(uint64_t legacy_max_generation = 0) noexcept {
        has_wal_tracking_marker_ = true;
        wal_legacy_max_generation_ = legacy_max_generation;
    }
    bool HasWalTrackingMarker() const noexcept { return has_wal_tracking_marker_; }
    uint64_t WalLegacyMaxGeneration() const noexcept { return wal_legacy_max_generation_; }

    // 功能: 序列化为 MANIFEST 记录载荷（tag+载荷平铺，仅写已设置字段）。
    // 返回: 编码字节串。磁盘格式，禁止改动（有逐字节回归守护）。const 可并发。
    std::string Encode() const;
    // 功能: 从字节流解码并整体替换本对象内容（先清空再填充）。
    // 参数: data/size 为一条记录的载荷。返回: false=未知 tag/截断/越界（损坏），
    //   此时对象内容不可用。仅恢复线程调用。
    bool Decode(const char* data, size_t size);

private:
    // 以下字段仅构建/解码线程访问；has_* 区分「未设置」与「值为 0」。
    uint64_t last_sequence_ = 0;       // 已提交最大序列号
    bool     has_last_sequence_ = false;
    uint64_t log_number_ = 0;          // 当前 WAL 文件号
    bool     has_log_number_ = false;
    uint64_t next_file_number_ = 0;    // 文件号预留上界
    bool     has_next_file_number_ = false;
    std::vector<FileMeta> added_files_;    // 本次新增的 SST 元数据列表
    std::vector<std::pair<int, uint64_t>> deleted_files_;  // 本次删除的 (层号,文件号)
    std::vector<WalGenerationEdit> wal_generation_edits_;
    std::vector<WalDurableBoundary> wal_durable_boundaries_;
    bool has_wal_tracking_marker_ = false;
    uint64_t wal_legacy_max_generation_ = 0;
};

} // namespace lsm
