#include "lsm/wal.h"
#include "wal_internal.h"

#include <algorithm>
#include <cstdio>
#include <limits>
#include <utility>

namespace lsm {
    using namespace wal_detail;

    // 崩溃恢复：全量读 WAL → 逐条校验 CRC/格式 → 解码进 records。
    // last_sequence：SST 已持久化的最大序列号，legacy 记录从它续号；
    // v2 记录自带序列号，只校验严格递增。
    // mode 分派三种恢复策略（默认 kTolerateCorruptedTail，与既有行为逐字节一致）：
    //   tolerate：尾部半写截断后重开追加句柄；中部损坏报 Corruption 拒绝打开。
    //   absolute：任何残缺（含尾部半写）都报 Corruption，不截断、不改文件。
    //   point_in_time：遇任何损坏停在最后一个完整记录处，截断文件、置 *stopped_early，
    //     返回 OK；调用方（DB）据停点丢弃更晚的 WAL 代际，实现"恢复到一致点"。
    // 截断/停点事件打 stderr 审计日志（后续 D.1 统一日志接口时替换）。
    // B.6 read_only=true：只解析不改文件——need_truncate 情形仅置 stopped_early
    //   并打审计日志，跳过 TruncateFile 与重开追加句柄（完整记录已收进 records）。
    Status WAL::Recover(uint64_t last_sequence, std::vector<Record>* records,
        WalRecoveryMode mode, bool* stopped_early, bool read_only,
        uint64_t durable_size, uint64_t durable_last_sequence, bool quiet) {
        if (!records) return Status::InvalidArgument("null WAL recovery output");
        std::lock_guard lk(mu_);
        records->clear();
        if (stopped_early) *stopped_early = false;
        if (last_sequence > kMaxAssignableSequenceNumber ||
            durable_last_sequence > kMaxAssignableSequenceNumber ||
            (durable_size == 0 && durable_last_sequence != 0) ||
            (durable_size != 0 && durable_last_sequence == 0))
            return Status::Corruption("WAL recovery sequence or durable boundary is outside its domain");

        std::unique_ptr<RandomAccessFile> rf;
        Status st = FileSystem::Default()->NewRandomAccessFile(path_, &rf);
        if (!st.ok()) return st;

        const uint64_t file_size = rf->Size();
        if (durable_size > file_size)
            return Status::Corruption("WAL file is shorter than its MANIFEST durable boundary");
        // 恢复上限 1GiB：防止异常巨大的 WAL 撑爆内存（正常轮转远小于此）。
        if (file_size > 1024ull * 1024 * 1024)
            return Status::Corruption("WAL file exceeds recovery limit");
        std::string buf(static_cast<size_t>(file_size), '\0');
        if (file_size != 0) {
            Slice result;
            st = rf->Read(0, file_size, &result, buf.data());
            if (!st.ok()) return st;
            if (result.size() != file_size)
                return Status::IOError("short read from WAL");
        }

        size_t p = 0;                              // 解析游标（字节偏移）
        bool durable_boundary_reached = (durable_size == 0);
        uint64_t durable_boundary_sequence = 0;
        uint64_t sequence_cursor = last_sequence;  // legacy 续号游标
        uint64_t last_record_sequence = 0;         // v2 递增性校验用
        Status parse_error;                        // 解析期遇到的首个损坏/错误
        // 逐条解析：外层头 8 字节 → CRC 校验 → 按 v2/legacy 分支解码。
        // 出错时按 mode 分派：tolerate/absolute 记错待循环后统一处理；
        // point_in_time 立即跳出，停在最后一个完整记录处。
        while (p < buf.size()) {
            const size_t record_start = p;
            const size_t remaining = buf.size() - p;
            if (remaining < 8) {
                // 不足一个外层头：尾部半写。tolerate 留待截断；absolute 报错；
                // point_in_time 停在已恢复的一致点。
                if (durable_size != 0 && record_start < durable_size)
                    return Status::Corruption("WAL is incomplete inside its MANIFEST durable boundary");
                if (mode == WalRecoveryMode::kAbsoluteConsistency)
                    parse_error = Status::Corruption("WAL tail is incomplete (absolute consistency)");
                else if (mode == WalRecoveryMode::kPointInTime)
                    parse_error = Status::Corruption("WAL tail is incomplete (point-in-time stop)");
                break;
            }
            uint32_t header = 0, crc = 0;
            std::memcpy(&header, buf.data() + p, sizeof(header));
            std::memcpy(&crc, buf.data() + p + sizeof(header), sizeof(crc));
            p += 8;
            const bool versioned = (header & kWalV2Flag) != 0;
            const uint32_t length = versioned ? (header & ~kWalV2Flag) : header;
            if (length == 0) {
                if (durable_size != 0 && record_start < durable_size)
                    return Status::Corruption("empty WAL record inside MANIFEST durable boundary");
                parse_error = Status::Corruption("empty WAL record");
                break;
            }
            // payload 不完整：回退游标到本条头之前，按尾部半写处理。
            if (length > buf.size() - p) {
                if (durable_size != 0 && record_start < durable_size)
                    return Status::Corruption("truncated WAL record inside MANIFEST durable boundary");
                p -= 8;
                if (mode == WalRecoveryMode::kAbsoluteConsistency)
                    parse_error = Status::Corruption("WAL tail is incomplete (absolute consistency)");
                else if (mode == WalRecoveryMode::kPointInTime)
                    parse_error = Status::Corruption("WAL tail is incomplete (point-in-time stop)");
                break;
            }
            const char* payload = buf.data() + p;
            // CRC 不符=文件中部损坏（非尾部半写）。tolerate/absolute 报错拒绝打开；
            // point_in_time 回退到本条头之前，停在最后一个完整记录处。
            if (CRC32C::Compute(payload, length) != crc) {
                if (durable_size != 0 && record_start < durable_size)
                    return Status::Corruption("WAL checksum mismatch inside MANIFEST durable boundary");
                parse_error = Status::Corruption("WAL checksum mismatch");
                if (mode == WalRecoveryMode::kPointInTime) p -= 8;
                break;
            }

            Record record;
            bool record_ok = false;
            if (versioned) {
                // v2：校验魔数/版本/类型/长度自洽，序列号必须严格递增。
                if (length < kV2HeaderSize ||
                    static_cast<uint8_t>(payload[0]) != kWalV2Marker ||
                    static_cast<uint8_t>(payload[1]) != kWalV2Version) {
                    parse_error = Status::Corruption("invalid WAL v2 record header");
                } else {
                    const uint8_t type = static_cast<uint8_t>(payload[2]);
                    if (type > static_cast<uint8_t>(RecordType::kRangeDeletion)) {
                        parse_error = Status::Corruption("invalid WAL value type");
                    } else {
                        record.type = static_cast<RecordType>(type);
                        record.sequence = GetU64LE(payload + 3);
                        const uint32_t key_length = GetU32LE(payload + 11);
                        const uint32_t value_length = GetU32LE(payload + 15);
                        if (static_cast<uint64_t>(kV2HeaderSize) + key_length + value_length != length) {
                            parse_error = Status::Corruption("invalid WAL key/value lengths");
                        } else if (record.sequence == 0 ||
                            record.sequence >= kMaxSequenceNumber ||
                            (last_record_sequence != 0 &&
                                record.sequence <= last_record_sequence)) {
                            // Sequence zero is reserved as the "no assigned sequence"
                            // sentinel by the writer/recovery state. Reject it explicitly:
                            // using last_record_sequence==0 alone as the "first record"
                            // marker would otherwise accept one or more zero-sequence
                            // records before the monotonicity check becomes active.
                            parse_error = Status::Corruption("WAL sequence is outside the 56-bit domain or not increasing");
                        } else {
                            last_record_sequence = record.sequence;
                            sequence_cursor = std::max(sequence_cursor, record.sequence);
                            record.key.assign(payload + kV2HeaderSize, key_length);
                            record.value.assign(payload + kV2HeaderSize + key_length, value_length);
                            record_ok = true;
                        }
                    }
                }
            } else {
                // legacy：无序列号字段，从 sequence_cursor 续号（兼容旧文件）。
                if (length < 9) {
                    parse_error = Status::Corruption("invalid legacy WAL record");
                } else {
                    const uint8_t type = static_cast<uint8_t>(payload[0]);
                    if (type > static_cast<uint8_t>(RecordType::kValue)) {
                        parse_error = Status::Corruption("invalid legacy WAL value type");
                    } else {
                        uint32_t key_length = 0, value_length = 0;
                        std::memcpy(&key_length, payload + 1, sizeof(key_length));
                        std::memcpy(&value_length, payload + 5, sizeof(value_length));
                        if (9ull + key_length + value_length != length) {
                            parse_error = Status::Corruption("invalid legacy WAL key/value lengths");
                        } else if (sequence_cursor >= kMaxAssignableSequenceNumber) {
                            parse_error = Status::Corruption("WAL sequence space exhausted");
                        } else {
                            record.sequence = ++sequence_cursor;
                            last_record_sequence = record.sequence;
                            record.type = static_cast<RecordType>(type);
                            record.key.assign(payload + 9, key_length);
                            record.value.assign(payload + 9 + key_length, value_length);
                            record_ok = true;
                        }
                    }
                }
            }
            if (!record_ok) {
                if (durable_size != 0 && record_start < durable_size)
                    return Status::Corruption("invalid WAL record inside MANIFEST durable boundary");
                // point_in_time：本条格式损坏，回退到本条头之前作为一致点。
                if (mode == WalRecoveryMode::kPointInTime) p -= 8;
                break;
            }
            const uint64_t record_sequence = record.sequence;
            records->push_back(std::move(record));
            p += length;
            if (durable_size != 0 && record_start < durable_size) {
                if (p > durable_size)
                    return Status::Corruption("MANIFEST durable boundary splits a WAL record");
                if (p == durable_size) {
                    durable_boundary_reached = true;
                    durable_boundary_sequence = record_sequence;
                    if (durable_boundary_sequence != durable_last_sequence)
                        return Status::Corruption(
                            "WAL sequence at MANIFEST durable boundary does not match metadata");
                }
            }
        }
        if (durable_size != 0 && !durable_boundary_reached)
            return Status::Corruption("MANIFEST durable boundary is not a WAL record boundary");

        // 解析期出错的分派：
        //   point_in_time：不报错，落到下方截断路径，停在一致点并标记 stopped_early。
        //   tolerate：仅当"无解析错误且确有尾部残留"才截断（中部损坏已在上面报错）。
        //   absolute：任何错误都直接返回，绝不截断、绝不改动文件。
        if (!parse_error.ok() && mode != WalRecoveryMode::kPointInTime)
            return parse_error;

        // 需要截断的两种情形：tolerate 的尾部半写（无解析错误）；point_in_time 的停点。
        const bool need_truncate = (p < buf.size()) &&
            (parse_error.ok() || mode == WalRecoveryMode::kPointInTime);
        if (need_truncate) {
            if (stopped_early) *stopped_early = true;
            // B.6: 只读打开绝不改动文件——尾部残留/停点只记日志，完整前缀已收齐。
            if (read_only) {
                // 完整性扫描会反复遇到活动 WAL 的未确认尾部；quiet 只抑制日志。
                if (!quiet) {
                    std::fprintf(stderr,
                        "[lsm] WAL recovery (read-only): ignored trailing bytes in %s "
                        "at byte %llu (mode=%s, records=%llu); file left untouched\n",
                        path_.c_str(), static_cast<unsigned long long>(p),
                        WalRecoveryModeName(mode),
                        static_cast<unsigned long long>(records->size()));
                }
            }
            else {
                std::fprintf(stderr,
                    "[lsm] WAL recovery: truncated %s at byte %llu (mode=%s, records=%llu)\n",
                    path_.c_str(), static_cast<unsigned long long>(p),
                    WalRecoveryModeName(mode),
                    static_cast<unsigned long long>(records->size()));
                rf.reset();
                {
                    std::lock_guard<std::mutex> io(io_mu_);
                    file_.reset();
                    st = FileSystem::Default()->TruncateFile(path_, p);
                    if (!st.ok()) return st;
                    open_status_ = FileSystem::Default()->NewAppendableFile(path_, &file_);
                    if (!open_status_.ok()) {
                        last_error_ = open_status_;
                        return open_status_;
                    }
                    // POSIX ftruncate changes file length in cache but does not
                    // make that metadata durable. Sync the reopened WAL before
                    // accepting new appends, or a crash can resurrect the corrupt tail.
                    st = file_->Sync();
                    if (!st.ok()) {
                        last_error_ = st;
                        return st;
                    }
                    if (file_ && tuning_.preallocate_bytes > 0)
                        file_->SetPreallocation(tuning_.preallocate_bytes);
                }
            }
        }
        if (sequence_cursor > kMaxAssignableSequenceNumber)
            return Status::Corruption("WAL sequence space exhausted");
        // 恢复后把下一序列号抬到已见最大值之后，避免与重放记录冲突。
        uint64_t cur = next_sequence_.load(std::memory_order_relaxed);
        while (cur < sequence_cursor + 1 &&
            !next_sequence_.compare_exchange_weak(cur, sequence_cursor + 1,
                std::memory_order_relaxed)) {}
        return Status::OK();
    }

    // 便捷重载：忽略错误、从 0 续号（仅测试/工具用）。
    std::vector<WAL::Record> WAL::Recover() {
        std::vector<Record> records;
        (void)Recover(0, &records);
        return records;
    }

    // 只增不减地抬高下一序列号（DB 恢复后对齐号段用）。

} // namespace lsm

