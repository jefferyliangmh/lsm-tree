// ============================================================================
// 文件: tests/test_wal_recovery.cpp
// 模块: WAL 恢复策略专项验证（lsm_wal_recovery_test，生产化 B.1）
//
// 覆盖三种恢复策略在各类损坏形态下的行为契约：
//   kTolerateCorruptedTail（默认）: 尾部半写截断后继续；中部损坏报 Corruption。
//   kAbsoluteConsistency: 任何残缺（含尾部半写）都报 Corruption，绝不改文件。
//   kPointInTime: 遇任何损坏停在最后一个完整记录处，截断并标记 stopped_early。
//
// 各 case 守护点:
//   case1: 干净 WAL 三模式均完整恢复，默认模式与旧签名逐字节一致。
//   case2: 尾部半写——tolerate 截断恢复 / absolute 报错且不改文件 / pit 停点截断。
//   case3: 中部 CRC 损坏——tolerate/absolute 报错 / pit 停在损坏前。
//   case4: 序列号乱序——三模式均视为损坏（pit 停在乱序前）。
//   case5: DB 级 kPointInTime——活动 WAL 尾部损坏后重开，前缀可读、后续可续写。
//   case6: DB 级 kAbsoluteConsistency——尾部损坏拒绝打开；默认模式可恢复。
//          兼守护"失败构造善后"：absolute 中途抛异常须释放目录锁，重开方能成功。
//   case7: 隔离对照——同 case6 写入与损坏但无失败构造在前，默认重开正常。
//   case8: CAS/CV 序列号耗尽边界，拒绝溢出且不消耗最后一个有效序列号。
//   case9: CAS leader 的 Append 抛异常时所有写者均终结，后续写入拒绝且 WAL 可恢复。
//   case10: CV/ticket 单条与批量 leader 的 Append 抛异常时所有写者终结；无锚点 Reset fail-closed。
//   case11: CV/ticket 单条与批量生产者在编码/入队分配失败时推进 ticket，不留下空洞；Reset 无锚点时拒绝。
//   case12: DB 层 CAS 写者在领取序列号前分配失败，释放 completion slot 且不冻结后续写入。
//   case13: DB 在 WAL 之前预留 completion vector 时 bad_alloc，返回 Status，不领取序列号，
//           后续写入可重试且恢复数据完整。
//   case14: completion slot 已释放而水位发布抛 bad_alloc——写入不可见、DB 冻结，重开从 WAL 恢复。
//   case15: CAS AppendBatch 在序号预留前分配失败（包括部分节点已创建）——不消耗序号，重试成功。
//   case16: WAL v2 序列号 0（即使 CRC 正确）在三种恢复模式下均视为损坏。
//   case17: 不同 WAL 代际之间序列号回退——DB 必须拒绝打开，不得静默跳过记录。
//   case18: WAL v2 的保留 56 位查询哨兵序列号即使 CRC 正确也必须拒绝。
//   case19: 最后一个可分配序列号经过 WAL→SST→重开保持原值；哨兵之后的写入被拒绝。
//   case20: 无参 Reset 缺少代际提交锚点时必须 fail-closed，保留所有旧段与写入能力。
//   case21: WAL generation/segment 文件名数字别名必须拒绝，避免重复标识与不确定重放顺序。
//   case22: uint32 segment index 耗尽时不得回绕为 base WAL 或 segment 0。
//   case23: 后台 segment 预建期间的无参 Reset 必须 fail-closed，不得改变活动段。
//   case31: 后台同步线程异常退出仍必须执行最终 Sync，并公开返回 sticky 错误。
//   case32: DB 轮转必须检查旧 WAL 的最终 Sync 状态，失败时 fail-closed。
//   case24: 无参 Reset 必须在任何目录操作前 fail-closed，不得消费目录同步故障注入。
//   case25: 活动 WAL generation 中间 segment 缺失时必须拒绝不完整恢复。
//   case26: POSIX NewAppendableFile 的 AppendAt 必须尊重显式偏移，不得被 O_APPEND 覆盖。
//   case27: 从非零活动 segment 调用无参 Reset 必须 fail-closed，并保留两个段。
//   case28: 活动 WAL 打开失败时不得启动后台线程创建孤儿后续 segment。
//   case29: WAL 尾部截断后必须 Sync 文件长度，Sync 失败不得报告恢复成功。
//   case30: replay floor 为 0 时，即使较新编号 WAL 存在，也不得缺失 legacy wal.log。
//   case39: Transactional retirement races CAS/legacy writers, uses MANIFEST kCreate,
//           returns a replacement WAL, preserves the old generation, and keeps the old
//           generation active when new-generation creation fails.
//   case40: Old-generation final Sync failure fails retirement without adopting the
//           pre-created replacement and preserves MANIFEST authority.
//   case41: Transactional retirement from a nonzero active segment retains old files and replayability.
//   case42: Uncertain MANIFEST kCreate Append/Sync outcomes preserve old/new files and reopen from authoritative metadata.
//   case43: Directory Sync before kCreate and new-WAL open after kCreate fail safely.
//   case44: RetireGeneration rejects mismatched replacement generation identity and sequence base.
//   case45: A CRC-valid WAL sequence hole is rejected within one generation and across generations.
//   case46: Transactional retirement waits for background SyncLoop segment precreation to finish,
//           retains every MANIFEST-published segment, and continues the global sequence.
//   case47: WAL Sync succeeds but MANIFEST durable-boundary Sync fails; reopen checks the committed prefix.
//   case48: Crash after replacement kCreate but before old-generation retirement; reopen replays both generations.
//   case49: Flush commits SST/replay floor/obsolete metadata before old-WAL deletion; failed deletion leaves a harmless orphan.
//   case50: Flush MANIFEST commit failure preserves the old replay floor and WAL recovery source.
//   case51: Recovery rejects a missing highest MANIFEST-published WAL segment.
//   case52: PL-D6 post-delete directory sync: obsolete-WAL sync failure fails Flush; obsolete-SST sync failure is best-effort.
//   case53: B18 real-callback deterministic out-of-order durable-boundary commits: segment-one commits
//           first while segment-zero's callback is paused; MANIFEST keeps strict per-segment sequence
//           order, reopen replays both records, and one-sided boundary advance is rejected.
// 注意事项: 可传 argv[1]=1..55 单跑某个 case；默认全跑。磁盘格式常量与
//           wal.cpp 保持一致（此处为测试侧独立编码，验证恢复解析的鲁棒性）。
// ============================================================================
#include "lsm/db.h"
#include "lsm/wal.h"
#include "lsm/crc32c.h"
#include "lsm/internal_key.h"
#include "lsm/version_edit.h"
#include "lsm/version_set.h"
#include "lsm/options.h"
#include "test_support.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#ifdef _WIN32
#include <malloc.h>
#endif
#include <string>
#include <thread>
#include <vector>

// Test executable only: deterministic, thread-local failure injection for the
// first/second allocation inside a WAL producer after it has reserved a ticket.
namespace wal_test_alloc {
    thread_local int fail_after = -1;
    thread_local bool failure_fired = false;
    thread_local size_t aligned_allocation_attempts = 0;

    inline void BeforeAllocation() {
        if (fail_after == 0) {
            fail_after = -1;
            failure_fired = true;
            throw std::bad_alloc();
        }
        if (fail_after > 0) --fail_after;
    }
}

void* operator new(std::size_t size) {
    wal_test_alloc::BeforeAllocation();
    if (void* p = std::malloc(size == 0 ? 1 : size)) return p;
    throw std::bad_alloc();
}

void* operator new[](std::size_t size) {
    return ::operator new(size);
}

// MpscQueue::Node is over-aligned. Its aligned allocation must participate in
// the same deterministic counter or a "fail after one node" test silently
// succeeds without ever exercising the partial-node cleanup path.
void* operator new(std::size_t size, std::align_val_t alignment) {
    wal_test_alloc::BeforeAllocation();
    ++wal_test_alloc::aligned_allocation_attempts;
    const std::size_t bytes = size == 0 ? 1 : size;
    const std::size_t align = static_cast<std::size_t>(alignment);
#ifdef _WIN32
    if (void* p = _aligned_malloc(bytes, align)) return p;
#else
    void* p = nullptr;
    if (posix_memalign(&p, align, bytes) == 0) return p;
#endif
    throw std::bad_alloc();
}

void* operator new[](std::size_t size, std::align_val_t alignment) {
    return ::operator new(size, alignment);
}

void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
void operator delete(void* p, std::align_val_t) noexcept {
#ifdef _WIN32
    _aligned_free(p);
#else
    std::free(p);
#endif
}
void operator delete[](void* p, std::align_val_t) noexcept {
#ifdef _WIN32
    _aligned_free(p);
#else
    std::free(p);
#endif
}
void operator delete(void* p, std::size_t, std::align_val_t) noexcept {
#ifdef _WIN32
    _aligned_free(p);
#else
    std::free(p);
#endif
}
void operator delete[](void* p, std::size_t, std::align_val_t) noexcept {
#ifdef _WIN32
    _aligned_free(p);
#else
    std::free(p);
#endif
}

namespace fs = std::filesystem;

class BlockingAppendableFileSystem final : public test::FaultInjectingFileSystem {
public:
    BlockingAppendableFileSystem(lsm::FileSystem* base,
        std::shared_ptr<test::FaultPlan> plan, std::string target_path)
        : test::FaultInjectingFileSystem(base, std::move(plan)),
          target_path_(std::move(target_path)) {}

    lsm::Status NewAppendableFile(const std::string& path,
        std::unique_ptr<lsm::WritableFile>* file) override {
        bool expected = false;
        if (path.find(target_path_) != std::string::npos &&
            blocked_once_.compare_exchange_strong(expected, true,
                std::memory_order_acq_rel)) {
            std::unique_lock<std::mutex> lock(mu_);
            blocked_ = true;
            cv_.notify_all();
            cv_.wait(lock, [&] { return released_; });
        }
        return test::FaultInjectingFileSystem::NewAppendableFile(path, file);
    }

    bool WaitUntilBlocked(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        return cv_.wait_for(lock, timeout, [&] { return blocked_; });
    }

    void Release() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            released_ = true;
        }
        cv_.notify_all();
    }

private:
    const std::string target_path_;
    std::atomic<bool> blocked_once_{false};
    std::mutex mu_;
    std::condition_variable cv_;
    bool blocked_ = false;
    bool released_ = false;
};

namespace {

    int g_failures = 0;   // 失败检查计数（决定退出码）

    // 功能: 打印单项检查结果并计数；fflush 保证崩溃时输出不丢。
    void Check(bool ok, const char* what) {
        if (ok) {
            std::printf("[  OK  ] %s\n", what);
        } else {
            std::printf("[ FAIL ] %s\n", what);
            ++g_failures;
        }
        std::fflush(stdout);
    }

    void Check(bool ok, const std::string& what) {
        Check(ok, what.c_str());
    }

    // 功能: 打印阶段进度标记。
    void Step(const char* what) {
        std::printf("[ .... ] %s\n", what);
        std::fflush(stdout);
    }

    // 功能: 测试数据根目录；LSM_TEST_DB_ROOT 优先（原生文件系统）。
    fs::path Root() {
        const char* configured = std::getenv("LSM_TEST_DB_ROOT");
        fs::path root = configured ? fs::path(configured)
            : fs::temp_directory_path() / "lsm_wal_recovery_tests";
        fs::create_directories(root);
        return root;
    }

    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // ------------------------------------------------------------------------
    // WAL v2 字节编码（测试侧独立实现，常量与 wal.cpp 一致）。
    // 外层头 8B: u32 len(最高位=v2 标志) | u32 crc32c(payload)
    // payload: marker(0xFF) | version(2) | type | u64 seq | u32 klen | u32 vlen | key | value
    // ------------------------------------------------------------------------
    constexpr uint32_t kFlag = 0x80000000u;
    constexpr uint8_t kMarker = 0xFF;
    constexpr uint8_t kVersion = 2;

    void PutU32LE(std::string* out, uint32_t v) {
        for (unsigned s = 0; s < 32; s += 8)
            out->push_back(static_cast<char>((v >> s) & 0xFF));
    }
    void PutU64LE(std::string* out, uint64_t v) {
        for (unsigned s = 0; s < 64; s += 8)
            out->push_back(static_cast<char>((v >> s) & 0xFF));
    }

    // 编码一条 v2 记录（含外层头）追加到 out。
    void EncodeV2(std::string* out, uint64_t seq, lsm::ValueType type,
        const std::string& key, const std::string& value) {
        std::string payload;
        payload.push_back(static_cast<char>(kMarker));
        payload.push_back(static_cast<char>(kVersion));
        payload.push_back(static_cast<char>(type));
        PutU64LE(&payload, seq);
        PutU32LE(&payload, static_cast<uint32_t>(key.size()));
        PutU32LE(&payload, static_cast<uint32_t>(value.size()));
        payload.append(key);
        payload.append(value);
        const uint32_t len = static_cast<uint32_t>(payload.size());
        PutU32LE(out, len | kFlag);
        PutU32LE(out, lsm::CRC32C::Compute(payload.data(), payload.size()));
        out->append(payload);
    }

    // Deterministically construct a tracked multi-segment WAL fixture without
    // depending on background rotation timing. Each file is synced and its
    // directory entry persisted before the matching MANIFEST publication.
    lsm::Status CreateTrackedWalSegmentsForTest(
        lsm::VersionSet& versions, const fs::path& dir,
        const std::vector<std::string>& segment_bytes,
        const std::vector<uint64_t>& last_sequences,
        uint64_t* generation, std::vector<uint64_t>* durable_sizes) {
        if (!generation || !durable_sizes || segment_bytes.empty() ||
            segment_bytes.size() != last_sequences.size())
            return lsm::Status::InvalidArgument("invalid tracked WAL fixture inputs");
        lsm::Status st = versions.NewFileNumber(generation);
        if (!st.ok()) return st;
        durable_sizes->clear();
        for (size_t index = 0; index < segment_bytes.size(); ++index) {
            const uint32_t segment = static_cast<uint32_t>(index);
            const std::string filename = segment == 0
                ? "WAL-" + std::to_string(*generation) + ".log"
                : "WAL-" + std::to_string(*generation) + "_" +
                    std::to_string(segment) + ".log";
            const std::string path = (dir / filename).generic_string();
            std::unique_ptr<lsm::WritableFile> file;
            st = lsm::FileSystem::Default()->NewAppendableFile(path, &file);
            if (!st.ok()) return st;
            if (file->Size() != 0)
                return lsm::Status::Corruption("tracked WAL fixture path is not empty");
            st = file->Append(lsm::Slice(segment_bytes[index]));
            if (!st.ok()) return st;
            st = file->Sync();
            if (!st.ok()) return st;
            const uint64_t durable_size = file->Size();
            file.reset();
            st = lsm::FileSystem::Default()->SyncDir(dir.generic_string());
            if (!st.ok()) return st;

            lsm::VersionEdit publish;
            publish.AddWalGeneration(segment == 0
                ? lsm::VersionEdit::WalGenerationAction::kCreate
                : lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                *generation, segment);
            st = versions.LogAndApply(&publish, {});
            if (!st.ok()) return st;

            lsm::VersionEdit boundary;
            boundary.AddWalDurableBoundary(
                *generation, segment, durable_size, last_sequences[index]);
            st = versions.LogAndApply(&boundary, {});
            if (!st.ok()) return st;
            durable_sizes->push_back(durable_size);
        }
        return lsm::Status::OK();
    }

    constexpr uint32_t kManifestV2Flag = 0x80000000u;

    std::string EncodeManifestV2(const lsm::VersionEdit& edit) {
        std::string payload(1, static_cast<char>(2));
        payload.append(edit.Encode());
        std::string record;
        PutU32LE(&record, static_cast<uint32_t>(payload.size()) | kManifestV2Flag);
        PutU32LE(&record, lsm::CRC32C::Compute(payload.data(), payload.size()));
        record.append(payload);
        return record;
    }

    // 编码一条 legacy 记录（无 v2 标志、无序列号字段）。
    void EncodeLegacy(std::string* out, lsm::ValueType type,
        const std::string& key, const std::string& value) {
        std::string payload;
        payload.push_back(static_cast<char>(type));
        PutU32LE(&payload, static_cast<uint32_t>(key.size()));
        PutU32LE(&payload, static_cast<uint32_t>(value.size()));
        payload.append(key);
        payload.append(value);
        PutU32LE(out, static_cast<uint32_t>(payload.size()));
        PutU32LE(out, lsm::CRC32C::Compute(payload.data(), payload.size()));
        out->append(payload);
    }

    // 功能: 把字节写入文件（截断重建）。
    void WriteBytes(const fs::path& path, const std::string& bytes) {
        fs::create_directories(path.parent_path());
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }

    // 功能: 读回文件全部字节。
    std::string ReadBytes(const fs::path& path) {
        std::ifstream in(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in),
            std::istreambuf_iterator<char>());
    }

    // 功能: 校验恢复出的记录序列与期望 (key,value) 列表一致。
    bool RecordsMatch(const std::vector<lsm::WAL::Record>& recs,
        const std::vector<std::pair<std::string, std::string>>& expect) {
        if (recs.size() != expect.size()) return false;
        for (size_t i = 0; i < recs.size(); ++i) {
            if (recs[i].key != expect[i].first || recs[i].value != expect[i].second)
                return false;
        }
        return true;
    }

    // ------------------------------------------------------------------------
    // case1: 干净 WAL——三模式均完整恢复；默认模式与旧签名逐字节一致。
    // ------------------------------------------------------------------------
    void TestCleanAllModes() {
        const fs::path dir = Root() / "clean";
        fs::remove_all(dir);
        const fs::path wal = dir / "wal.log";
        std::string bytes;
        std::vector<std::pair<std::string, std::string>> expect;
        for (int i = 0; i < 5; ++i) {
            EncodeV2(&bytes, static_cast<uint64_t>(i + 1), lsm::ValueType::kValue,
                Key(i), Val(i));
            expect.emplace_back(Key(i), Val(i));
        }
        WriteBytes(wal, bytes);

        const lsm::WalRecoveryMode modes[] = {
            lsm::WalRecoveryMode::kTolerateCorruptedTail,
            lsm::WalRecoveryMode::kAbsoluteConsistency,
            lsm::WalRecoveryMode::kPointInTime };
        bool all_ok = true;
        for (auto mode : modes) {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            bool stopped = true;
            auto st = w.Recover(0, &recs, mode, &stopped);
            if (!st.ok() || stopped || !RecordsMatch(recs, expect)) all_ok = false;
        }
        Check(all_ok, "case1 干净 WAL 三模式均完整恢复且未触发停点");

        // 默认模式（新签名缺省参数）与旧两参签名恢复结果一致，文件字节不变。
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> a, b;
            auto sa = w.Recover(0, &a);
            auto sb = w.Recover(0, &b, lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr);
            Check(sa.ok() && sb.ok() && RecordsMatch(a, expect) && RecordsMatch(b, expect)
                && ReadBytes(wal) == bytes,
                "case1 默认模式与旧签名一致且文件逐字节不变");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case2: 尾部半写——在完整记录后追加残缺字节。
    //   tolerate: 截断恢复前缀；absolute: 报错且文件不变；pit: 停点截断。
    // ------------------------------------------------------------------------
    void TestTailIncomplete() {
        const fs::path dir = Root() / "tail";
        fs::remove_all(dir);
        const fs::path wal = dir / "wal.log";
        std::string good;
        std::vector<std::pair<std::string, std::string>> expect;
        for (int i = 0; i < 3; ++i) {
            EncodeV2(&good, static_cast<uint64_t>(i + 1), lsm::ValueType::kValue,
                Key(i), Val(i));
            expect.emplace_back(Key(i), Val(i));
        }
        // 尾部追加 5 个字节（不足一个外层头），模拟崩溃时的半写。
        const std::string torn = good + std::string("\x01\x02\x03\x04\x05", 5);
        WriteBytes(wal, torn);

        // tolerate: 恢复前缀、截断文件到 good 长度。
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            bool stopped = false;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kTolerateCorruptedTail, &stopped);
            Check(st.ok() && stopped && RecordsMatch(recs, expect) && ReadBytes(wal) == good,
                "case2 tolerate 尾部半写截断恢复前缀");
        }
        // absolute: 报错，且绝不改动文件（重新写入 torn 后验证）。
        WriteBytes(wal, torn);
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            bool stopped = false;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kAbsoluteConsistency, &stopped);
            Check(st.IsCorruption() && ReadBytes(wal) == torn,
                "case2 absolute 尾部半写报错且文件不变");
        }
        // point_in_time: 停点截断，恢复前缀。
        WriteBytes(wal, torn);
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            bool stopped = false;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kPointInTime, &stopped);
            Check(st.ok() && stopped && RecordsMatch(recs, expect) && ReadBytes(wal) == good,
                "case2 point-in-time 尾部半写停点截断");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case29: A WAL tail repair is incomplete until the truncated file length
    // has been synced. Propagate a Sync failure instead of accepting recovery.
    // ------------------------------------------------------------------------
    void TestWalTailTruncateSyncFailure() {
        const fs::path dir = Root() / "wal_tail_truncate_sync_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const fs::path wal_path = dir / "WAL-782.log";
        std::string good;
        EncodeV2(&good, 1, lsm::ValueType::kValue, Key(0), Val(0));
        const std::string torn = good + std::string("\x01\x02\x03", 3);
        WriteBytes(wal_path, torn);

        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        {
            lsm::WAL wal(wal_path.generic_string(), false, 1);
            test::ScopedFileSystemOverride override_fs(&injected);
            plan->Arm(test::FaultPoint::kSync, wal_path.generic_string());
            std::vector<lsm::WAL::Record> records;
            const lsm::Status status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail);
            Check(!status.ok() && records.size() == 1,
                "case29 WAL recovery propagates Sync failure after tail truncation");
            Check(!plan->IsArmed(), "case29 truncated WAL Sync failure was consumed");
        }
        Check(ReadBytes(wal_path) == good,
            "case29 the incomplete tail is removed even though durability was not confirmed");
        {
            lsm::WAL reopened(wal_path.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> records;
            Check(reopened.Recover(0, &records,
                lsm::WalRecoveryMode::kAbsoluteConsistency).ok() && records.size() == 1,
                "case29 a subsequent strict recovery reads the complete prefix");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case3: 中部 CRC 损坏——翻转第二条记录 payload 的一个字节。
    //   tolerate/absolute: 报错；pit: 停在第一条（损坏前）。
    // ------------------------------------------------------------------------
    void TestMidCorruption() {
        const fs::path dir = Root() / "mid";
        fs::remove_all(dir);
        const fs::path wal = dir / "wal.log";
        // 先单独编码第一条，得到其字节长度，用于定位第二条 payload。
        std::string first;
        EncodeV2(&first, 1, lsm::ValueType::kValue, Key(0), Val(0));
        std::string bytes = first;
        EncodeV2(&bytes, 2, lsm::ValueType::kValue, Key(1), Val(1));
        EncodeV2(&bytes, 3, lsm::ValueType::kValue, Key(2), Val(2));
        // 第二条 payload 起点 = first.size() + 8（外层头）；翻转魔数字节使 CRC 不符。
        const size_t corrupt_at = first.size() + 8;
        bytes[corrupt_at] = static_cast<char>(bytes[corrupt_at] ^ 0xFF);
        WriteBytes(wal, bytes);

        std::vector<std::pair<std::string, std::string>> prefix;
        prefix.emplace_back(Key(0), Val(0));

        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr);
            Check(st.IsCorruption(), "case3 tolerate 中部损坏报 Corruption");
        }
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr);
            Check(st.IsCorruption(), "case3 absolute 中部损坏报 Corruption");
        }
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            bool stopped = false;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kPointInTime, &stopped);
            Check(st.ok() && stopped && RecordsMatch(recs, prefix)
                && ReadBytes(wal) == first,
                "case3 point-in-time 中部损坏停在损坏前并截断");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case4: 序列号乱序——第二条 seq 不大于第一条，三模式均视为损坏。
    // ------------------------------------------------------------------------
    void TestSequenceDisorder() {
        const fs::path dir = Root() / "disorder";
        fs::remove_all(dir);
        const fs::path wal = dir / "wal.log";
        std::string first;
        EncodeV2(&first, 5, lsm::ValueType::kValue, Key(0), Val(0));
        std::string bytes = first;
        EncodeV2(&bytes, 5, lsm::ValueType::kValue, Key(1), Val(1));  // seq 未递增
        WriteBytes(wal, bytes);

        std::vector<std::pair<std::string, std::string>> prefix;
        prefix.emplace_back(Key(0), Val(0));

        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr);
            Check(st.IsCorruption(), "case4 tolerate 序列乱序报 Corruption");
        }
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr);
            Check(st.IsCorruption(), "case4 absolute 序列乱序报 Corruption");
        }
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> recs;
            bool stopped = false;
            auto st = w.Recover(0, &recs, lsm::WalRecoveryMode::kPointInTime, &stopped);
            Check(st.ok() && stopped && RecordsMatch(recs, prefix),
                "case4 point-in-time 序列乱序停在乱序前");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case5: DB 级 kPointInTime——活动 WAL 尾部损坏后重开，前缀可读、可续写。
    // ------------------------------------------------------------------------
    void TestDbPointInTime() {
        const fs::path dir = Root() / "db_pit";
        fs::remove_all(dir);
        constexpr int N = 6;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = true;                 // 每条落盘，便于精确构造尾部损坏
            opt.wal_sync_interval_us = 0;        // 严格每批落盘（库默认已改预算 10ms）
            opt.memtable_bytes = 64ull * 1024 * 1024;  // 大表，避免轮转/flush
            lsm::DB db(opt);
            for (int i = 0; i < N; ++i) db.Put(Key(i), Val(i));
            // 不 Flush 直接析构：数据全在活动 WAL。
        }
        // 找到活动 WAL（wal.log 或 WAL-*.log），追加尾部半写字节。
        fs::path wal_path;
        for (const auto& e : fs::directory_iterator(dir)) {
            const auto name = e.path().filename().generic_string();
            if (name == "wal.log" || (name.rfind("WAL-", 0) == 0 &&
                e.path().extension() == ".log")) {
                wal_path = e.path();
            }
        }
        Check(!wal_path.empty(), "case5 找到活动 WAL 文件");
        {
            std::ofstream app(wal_path, std::ios::binary | std::ios::app);
            const char junk[] = "\x01\x02\x03\x04\x05";
            app.write(junk, 5);
        }
        // kPointInTime 重开：截断尾部、恢复全部前缀。
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.wal_recovery_mode = lsm::WalRecoveryMode::kPointInTime;
            lsm::DB db(opt);
            std::string got;
            bool ok = true;
            for (int i = 0; i < N; ++i) {
                auto st = db.Get(Key(i), &got);
                if (!st.ok() || got != Val(i)) { ok = false; break; }
            }
            Check(ok, "case5 point-in-time 重开后前缀数据全部可读");
            // 续写新键，验证恢复后序列号衔接正确、可正常服务。
            auto st = db.Put(Key(N), Val(N));
            Check(st.ok(), "case5 point-in-time 恢复后可继续写入");
        }
        // 再次重开（默认模式），新键应已持久化。
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::DB db(opt);
            std::string got;
            auto st = db.Get(Key(N), &got);
            Check(st.ok() && got == Val(N), "case5 续写数据再次重启后可读");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case6: DB 级 kAbsoluteConsistency——尾部损坏拒绝打开；默认模式可恢复。
    // ------------------------------------------------------------------------
    void TestDbAbsolute() {
        const fs::path dir = Root() / "db_abs";
        fs::remove_all(dir);
        constexpr int N = 4;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;   // 严格每批落盘（库默认已改预算 10ms）
            opt.memtable_bytes = 64ull * 1024 * 1024;
            lsm::DB db(opt);
            for (int i = 0; i < N; ++i) db.Put(Key(i), Val(i));
        }
        fs::path wal_path;
        for (const auto& e : fs::directory_iterator(dir)) {
            const auto name = e.path().filename().generic_string();
            if (name == "wal.log" || (name.rfind("WAL-", 0) == 0 &&
                e.path().extension() == ".log")) {
                wal_path = e.path();
            }
        }
        {
            std::ofstream app(wal_path, std::ios::binary | std::ios::app);
            const char junk[] = "\x01\x02\x03\x04\x05";
            app.write(junk, 5);
        }
        // absolute: 构造必须抛异常（拒绝打开）。
        bool threw = false;
        try {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.wal_recovery_mode = lsm::WalRecoveryMode::kAbsoluteConsistency;
            lsm::DB db(opt);
        } catch (const std::exception&) {
            threw = true;
        }
        Check(threw, "case6 absolute 尾部损坏拒绝打开");
        // 默认 tolerate: 截断后正常恢复。★ 本步同时守护"失败构造善后"：
        // absolute 构造中途抛异常必须释放目录锁（CtorLockGuard），否则此处
        // 重开会因 LOCK 仍被泄漏句柄持有而加锁失败/崩溃。
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::DB db(opt);
            std::string got;
            bool ok = true;
            for (int i = 0; i < N; ++i) {
                auto st = db.Get(Key(i), &got);
                if (!st.ok() || got != Val(i)) { ok = false; break; }
            }
            Check(ok, "case6 默认模式截断尾部后正常恢复（失败构造已释放锁）");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case7: 隔离对照——与 case6 相同的 N=4+sync 写入与尾部损坏，但跳过
    //   absolute 失败构造，直接默认重开。用于判定崩溃是否由"构造中途抛异常"
    //   的清理路径触发（若本例通过而 case6 崩溃，则问题在失败构造的善后）。
    // ------------------------------------------------------------------------
    void TestDbDefaultOnly() {
        const fs::path dir = Root() / "db_default_only";
        fs::remove_all(dir);
        constexpr int N = 4;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;   // 严格每批落盘（库默认已改预算 10ms）
            opt.memtable_bytes = 64ull * 1024 * 1024;
            lsm::DB db(opt);
            for (int i = 0; i < N; ++i) db.Put(Key(i), Val(i));
        }
        fs::path wal_path;
        for (const auto& e : fs::directory_iterator(dir)) {
            const auto name = e.path().filename().generic_string();
            if (name == "wal.log" || (name.rfind("WAL-", 0) == 0 &&
                e.path().extension() == ".log")) {
                wal_path = e.path();
            }
        }
        {
            std::ofstream app(wal_path, std::ios::binary | std::ios::app);
            const char junk[] = "\x01\x02\x03\x04\x05";
            app.write(junk, 5);
        }
        // 直接默认 tolerate 重开（无 absolute 失败构造在前）。
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::DB db(opt);
            std::string got;
            bool ok = true;
            for (int i = 0; i < N; ++i) {
                auto st = db.Get(Key(i), &got);
                if (!st.ok() || got != Val(i)) { ok = false; break; }
            }
            Check(ok, "case7 无失败构造在前时默认重开正常恢复");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case8: sequence exhaustion is rejected without wrapping or consuming a range.
    // Both the ticket/CV allocator and the CAS/MPSC allocator must share the same
    // usable sequence domain; kMaxSequenceNumber is the 56-bit internal-key probe sentinel.
    // ------------------------------------------------------------------------
    void TestSequenceExhaustion() {
        const auto max_seq = lsm::kMaxSequenceNumber;
        for (bool cas : { false, true }) {
            const fs::path dir = Root() / (cas ? "seq_cas" : "seq_cv");
            fs::remove_all(dir);
            fs::create_directories(dir);
            lsm::WAL::Tuning tuning;
            tuning.cas_leader = cas;

            {
                lsm::WAL wal((dir / "at_max.log").generic_string(), false,
                    max_seq, false, tuning);
                uint64_t seq = 99;
                auto st = wal.Append("key", "value", lsm::RecordType::kValue, &seq, false);
                Check(!st.ok() && seq == 0,
                    cas ? "case8 CAS single write rejects exhausted sequence"
                        : "case8 CV single write rejects exhausted sequence");
            }

            {
                lsm::WAL wal((dir / "batch.log").generic_string(), false,
                    max_seq - 1, false, tuning);
                std::vector<lsm::WriteBatch::Entry> batch = {
                    { lsm::RecordType::kValue, "a", "1" },
                    { lsm::RecordType::kValue, "b", "2" }
                };
                uint64_t first = 99;
                auto st = wal.AppendBatch(batch, &first, false);
                Check(!st.ok() && first == 0,
                    cas ? "case8 CAS batch rejects range crossing exhaustion"
                        : "case8 CV batch rejects range crossing exhaustion");

                uint64_t seq = 0;
                st = wal.Append("last-valid", "value", lsm::RecordType::kValue, &seq, false);
                Check(st.ok() && seq == max_seq - 1,
                    cas ? "case8 CAS failed batch consumes no sequence"
                        : "case8 CV failed batch consumes no sequence");

                seq = 99;
                st = wal.Append("after", "value", lsm::RecordType::kValue, &seq, false);
                Check(!st.ok() && seq == 0,
                    cas ? "case8 CAS allocator remains exhausted without wrap"
                        : "case8 CV allocator remains exhausted without wrap");
            }
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case9: CAS leader 的 WritableFile 异常必须转成粘性错误并唤醒所有写者。
    // ------------------------------------------------------------------------
    void TestCasAppendException() {
        const fs::path dir = Root() / "cas_append_exception";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const std::string wal_path = (dir / "wal.log").generic_string();

        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride fs_override(&injected);
        plan->Arm(test::FaultPoint::kAppend, wal_path,
            test::FaultAction::kThrowException);

        lsm::WAL::Tuning tuning;
        tuning.cas_leader = true;
        tuning.cas_batch_us = 1000;
        {
            lsm::WAL wal(wal_path, false, 1, false, tuning);
            constexpr int kWriters = 8;
            std::vector<lsm::Status> results(kWriters);
            std::atomic<int> ready{ 0 };
            std::atomic<bool> go{ false };
            std::atomic<int> escaped{ 0 };
            std::vector<std::thread> writers;
            writers.reserve(kWriters);
            for (int i = 0; i < kWriters; ++i) {
                writers.emplace_back([&, i] {
                    ready.fetch_add(1, std::memory_order_release);
                    while (!go.load(std::memory_order_acquire))
                        std::this_thread::yield();
                    try {
                        results[i] = wal.Append(Key(100 + i), Val(100 + i),
                            lsm::RecordType::kValue, nullptr, false);
                    } catch (...) {
                        escaped.fetch_add(1, std::memory_order_relaxed);
                    }
                });
            }
            while (ready.load(std::memory_order_acquire) != kWriters)
                std::this_thread::yield();
            go.store(true, std::memory_order_release);
            for (auto& writer : writers) writer.join();

            bool all_failed = true;
            for (const auto& result : results)
                if (result.ok()) all_failed = false;
            Check(escaped.load(std::memory_order_relaxed) == 0,
                "case9 CAS Append exception does not escape writer API");
            Check(all_failed,
                "case9 CAS writers receive terminal failure after Append exception");
            Check(!plan->IsArmed(),
                "case9 injected Append exception was consumed");

            auto retry = wal.Append("after-error", "value",
                lsm::RecordType::kValue, nullptr, false);
            Check(!retry.ok(),
                "case9 CAS WAL keeps the I/O error sticky and rejects later writes");

            std::vector<lsm::WAL::Record> records;
            auto recovered = wal.Recover(0, &records);
            Check(recovered.ok() && records.empty(),
                "case9 exception path leaves a recoverable empty WAL");
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case10: 传统 CV/ticket leader 的 Append 异常必须释放 leader 并终结队列。
    // ------------------------------------------------------------------------
    void TestLegacyLeaderAppendException() {
        auto run_case = [](bool direct_encode, bool batch) {
            const std::string suffix = std::string(direct_encode ? "direct" : "legacy") +
                (batch ? "_batch" : "_single");
            const fs::path dir = Root() / ("legacy_append_exception_" + suffix);
            fs::remove_all(dir);
            fs::create_directories(dir);
            const std::string wal_path = (dir / "wal.log").generic_string();

            auto plan = std::make_shared<test::FaultPlan>();
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride fs_override(&injected);
            plan->Arm(test::FaultPoint::kAppend, wal_path,
                test::FaultAction::kThrowException);

            lsm::WAL::Tuning tuning;
            tuning.cas_leader = false;
            tuning.direct_encode = direct_encode;
            {
                lsm::WAL wal(wal_path, false, 1, false, tuning);
                constexpr int kWriters = 8;
                std::vector<lsm::Status> results(kWriters);
                std::atomic<int> ready{ 0 };
                std::atomic<bool> go{ false };
                std::atomic<int> escaped{ 0 };
                std::vector<std::thread> writers;
                writers.reserve(kWriters);
                for (int i = 0; i < kWriters; ++i) {
                    writers.emplace_back([&, i] {
                        ready.fetch_add(1, std::memory_order_release);
                        while (!go.load(std::memory_order_acquire))
                            std::this_thread::yield();
                        try {
                            if (batch) {
                                std::vector<lsm::WriteBatch::Entry> entries = {
                                    { lsm::RecordType::kValue, Key(200 + i), Val(200 + i) },
                                    { lsm::RecordType::kValue, Key(300 + i), Val(300 + i) }
                                };
                                results[i] = wal.AppendBatch(entries, nullptr, false);
                            } else {
                                results[i] = wal.Append(Key(200 + i), Val(200 + i),
                                    lsm::RecordType::kValue, nullptr, false);
                            }
                        } catch (...) {
                            escaped.fetch_add(1, std::memory_order_relaxed);
                        }
                    });
                }
                while (ready.load(std::memory_order_acquire) != kWriters)
                    std::this_thread::yield();
                go.store(true, std::memory_order_release);
                for (auto& writer : writers) writer.join();

                bool all_failed = true;
                for (const auto& result : results)
                    if (result.ok()) all_failed = false;
                Check(escaped.load(std::memory_order_relaxed) == 0,
                    "case10 legacy Append exception does not escape writer API");
                Check(all_failed,
                    "case10 legacy concurrent writers receive terminal failure");
                Check(!plan->IsArmed(),
                    "case10 legacy injected Append exception was consumed");

                // All producers have joined: this already proves the leader/ticket
                // path reached a terminal state. The old in-place Reset used to
                // clear the sticky error, but is now deliberately disabled because
                // it has no new-generation identity or durable commit anchor.
                auto reset = wal.RetireGeneration(nullptr, nullptr);
                Check(reset.code() == lsm::Code::kInvalidArgument,
                    "case10 no-argument Reset fails closed without a generation commit anchor");
                auto retry = wal.Append("after-reset-rejection", "value",
                    lsm::RecordType::kValue, nullptr, false);
                Check(!retry.ok(),
                    "case10 rejected Reset does not clear the sticky append failure");

                std::vector<lsm::WAL::Record> records;
                auto recovered = wal.Recover(0, &records);
                Check(recovered.ok() && records.empty(),
                    "case10 legacy exception path leaves a recoverable empty WAL");
            }
            fs::remove_all(dir);
        };

        for (bool direct_encode : { false, true }) {
            for (bool batch : { false, true })
                run_case(direct_encode, batch);
        }
    }


    // ------------------------------------------------------------------------
    // case11: legacy ticket 在编码/入队分配失败后必须推进，不留下 ticket hole。
    // ------------------------------------------------------------------------
    void TestLegacyProducerAllocationFailure() {
        auto run_case = [](bool direct_encode, bool batch, int fail_after) {
            const std::string suffix = std::string(direct_encode ? "direct" : "legacy") +
                (batch ? "_batch" : "_single") + "_alloc" + std::to_string(fail_after);
            const fs::path dir = Root() / ("legacy_ticket_alloc_" + suffix);
            fs::remove_all(dir);
            fs::create_directories(dir);
            const std::string wal_path = (dir / "wal.log").generic_string();

            lsm::WAL::Tuning tuning;
            tuning.cas_leader = false;
            tuning.direct_encode = direct_encode;
            {
                lsm::WAL wal(wal_path, false, 1, false, tuning);
                const std::string key = "alloc-key";
                const std::string value = "alloc-value";
                std::vector<lsm::WriteBatch::Entry> entries = {
                    { lsm::RecordType::kValue, key, value }
                };
                lsm::Status result;
                bool escaped = false;
                bool fired = false;
                std::thread writer([&] {
                    wal_test_alloc::fail_after = fail_after;
                    wal_test_alloc::failure_fired = false;
                    try {
                        result = batch
                            ? wal.AppendBatch(entries, nullptr, false)
                            : wal.Append(key, value, lsm::RecordType::kValue, nullptr, false);
                    } catch (...) {
                        escaped = true;
                    }
                    fired = wal_test_alloc::failure_fired;
                    wal_test_alloc::fail_after = -1;
                });
                writer.join();

                Check(fired, "case11 allocation failure hit the selected producer allocation");
                Check(!escaped, "case11 producer allocation exception is converted to Status");
                Check(!result.ok(), "case11 failed producer ticket returns an error");

                auto retry = wal.Append("retry-key", "retry-value",
                    lsm::RecordType::kValue, nullptr, false);
                Check(!retry.ok(), "case11 sticky producer failure rejects later writes");

                // The producer thread has joined, so no ticket can remain in flight.
                // Reset itself must not mutate this generation without an external
                // generation identity and MANIFEST commit anchor.
                auto reset = wal.RetireGeneration(nullptr, nullptr);
                Check(reset.code() == lsm::Code::kInvalidArgument,
                    "case11 no-argument Reset fails closed without a generation commit anchor");
                auto still_failed = wal.Append("after-reset-rejection", "value",
                    lsm::RecordType::kValue, nullptr, false);
                Check(!still_failed.ok(),
                    "case11 rejected Reset preserves the sticky producer failure");
                std::vector<lsm::WAL::Record> records;
                auto recovered = wal.Recover(0, &records);
                Check(recovered.ok() && records.empty(),
                    "case11 failed producer ticket leaves a recoverable empty WAL");
            }
            fs::remove_all(dir);
        };

        for (bool direct_encode : { false, true }) {
            for (bool batch : { false, true }) {
                run_case(direct_encode, batch, 0);
                run_case(direct_encode, batch, 1);
            }
        }
    }

    // ------------------------------------------------------------------------
    // case12: DB 层 WAL 写入在序列号分配前发生 bad_alloc。该批没有领取
    // 序列号，也没有触碰 WAL；DB 应返回 IOError、释放 completion slot，
    // 但不能错误冻结整库。后续写入应复用未消耗的序列号并正常持久化。
    // ------------------------------------------------------------------------
    void TestDbPreSequenceWalAllocationFailureDoesNotFreeze() {
        const fs::path dir = Root() / "db_pre_sequence_alloc_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = false;
        opt.wal_cas = true;
        opt.wal_cas_batch_us = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;

        {
            lsm::DB db(opt);
            lsm::WriteBatch seed;
            seed.Put("seed", "seed-value");
            Check(db.Write(seed).ok(),
                "case12 seed write succeeds and pre-reserves completion storage");

            lsm::WriteBatch failed_batch;
            failed_batch.Put("must-not-exist", "value");
            lsm::Status failed_status;
            bool escaped = false;
            bool fired = false;
            wal_test_alloc::fail_after = 0;
            wal_test_alloc::failure_fired = false;
            try {
                failed_status = db.Write(failed_batch);
            }
            catch (...) {
                escaped = true;
            }
            fired = wal_test_alloc::failure_fired;
            wal_test_alloc::fail_after = -1;

            Check(fired, "case12 allocation failure hits CAS node before sequence reservation");
            Check(!escaped, "case12 DB Write converts pre-sequence allocation exception to Status");
            Check(!failed_status.ok(), "case12 failed pre-sequence write is not acknowledged");

            lsm::WriteBatch retry_batch;
            retry_batch.Put("retry", "retry-value");
            Check(db.Write(retry_batch).ok(),
                "case12 pre-sequence allocation failure does not freeze later writes");

            std::string value;
            Check(db.Get("seed", &value).ok() && value == "seed-value",
                "case12 prior committed key remains intact");
            Check(db.Get("must-not-exist", &value).IsNotFound(),
                "case12 failed pre-sequence key is absent");
            Check(db.Get("retry", &value).ok() && value == "retry-value",
                "case12 retry key is visible");
            Check(db.Flush().ok(), "case12 retry data flushes successfully");
        }

        {
            lsm::DB reopened(opt);
            std::string value;
            Check(reopened.Get("seed", &value).ok() && value == "seed-value",
                "case12 seed survives reopen");
            Check(reopened.Get("must-not-exist", &value).IsNotFound(),
                "case12 failed pre-sequence key stays absent after reopen");
            Check(reopened.Get("retry", &value).ok() && value == "retry-value",
                "case12 retry survives reopen");
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case13: DB 在触碰 WAL 之前为 completion watermark 预留 vector 容量时
    // bad_alloc。异常必须转换为 Status；不领取序列号、不冻结 DB，也不留下
    // completion slot reservation。后续写应成功，Flush/重开后数据完整。
    // ------------------------------------------------------------------------
    void TestDbCompletionReservationFailureDoesNotEscapeOrFreeze() {
        const fs::path dir = Root() / "db_completion_reservation_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = false;
        opt.wal_cas = true;
        opt.wal_cas_batch_us = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;

        {
            lsm::DB db(opt);
            lsm::WriteBatch failed_batch;
            failed_batch.Put("reserve-fail", "value");
            lsm::Status failed_status;
            bool escaped = false;

            // No writes have reserved completion capacity yet. The first
            // allocation in WriteInternal is completed_ranges_.reserve().
            wal_test_alloc::failure_fired = false;
            wal_test_alloc::fail_after = 0;
            try {
                failed_status = db.Write(failed_batch);
            }
            catch (...) {
                escaped = true;
            }
            const bool failure_fired = wal_test_alloc::failure_fired;
            wal_test_alloc::fail_after = -1;

            Check(failure_fired, "case13 bad_alloc hits completion vector reserve");
            Check(!escaped, "case13 completion reserve exception is converted to Status");
            Check(!failed_status.ok(), "case13 failed reservation is not acknowledged");

            lsm::WriteBatch retry_batch;
            retry_batch.Put("reserve-retry", "retry-value");
            Check(db.Write(retry_batch).ok(),
                "case13 pre-WAL reserve failure does not freeze later writes");
            std::string value;
            Check(db.Get("reserve-fail", &value).IsNotFound(),
                "case13 failed write is absent");
            Check(db.Get("reserve-retry", &value).ok() && value == "retry-value",
                "case13 retry write is visible");
            Check(db.Flush().ok(), "case13 retry write Flush succeeds");
        }
        {
            lsm::DB reopened(opt);
            std::string value;
            Check(reopened.Get("reserve-fail", &value).IsNotFound(),
                "case13 failed write remains absent after reopen");
            Check(reopened.Get("reserve-retry", &value).ok() &&
                  value == "retry-value",
                "case13 retry write survives reopen");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case14: CompleteSequenceRange 在消费 completion slot 后、发布连续水位前
    // 抛 bad_alloc。Write 必须返回 IOError，当前进程不可见该批并拒绝后续写；
    // 析构不能 Flush 掉未完成批，重开必须从 WAL 恢复完整值。
    // ------------------------------------------------------------------------
    void TestCompletionWatermarkFailureAfterSlotReleaseFreezesAndRecovers() {
        // Exercise both implementation branches: SkipList uses concurrent Add,
        // while AppendOnlySimd serializes Add under memtable_mu_.
        const lsm::MemTableType types[] = {
            lsm::MemTableType::kSkipList,
            lsm::MemTableType::kAppendOnlySimd
        };
        constexpr size_t kMemtableTypeCount = sizeof(types) / sizeof(types[0]);
        for (size_t index = 0; index < kMemtableTypeCount; ++index) {
            const fs::path dir = Root() /
                (std::string("completion_watermark_after_slot_failure_") +
                    std::to_string(index));
            fs::remove_all(dir);
            fs::create_directories(dir);

            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_type = types[index];
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;
            opt.memtable_entries = 100000;
            opt.memtable_bytes = 64ull * 1024 * 1024;
            opt.immutable_stop_threshold = 8;

            {
                lsm::DB db(opt);
                lsm::WriteBatch batch;
                batch.Put("watermark-pending", "durable-value");
                lsm::DB::FailNextCompletionRangeAfterSlotReleaseForTesting();

                lsm::Status write_status;
                bool escaped = false;
                try {
                    write_status = db.Write(batch);
                }
                catch (...) {
                    escaped = true;
                }
                Check(!escaped,
                    "case14 completion watermark bad_alloc is converted to Status");
                Check(!write_status.ok(),
                    "case14 write is not acknowledged before contiguous watermark publication");

                std::string value;
                Check(db.Get("watermark-pending", &value).IsNotFound(),
                    "case14 value above unpublished watermark stays invisible");
                lsm::WriteBatch later;
                later.Put("must-not-append", "value");
                Check(!db.Write(later).ok(),
                    "case14 DB freezes later writes after watermark publication failure");
            }
            {
                lsm::DB reopened(opt);
                std::string value;
                Check(reopened.Get("watermark-pending", &value).ok() &&
                      value == "durable-value",
                    "case14 reopen replays the complete WAL batch");
                Check(reopened.Get("must-not-append", &value).IsNotFound(),
                    "case14 rejected later write is absent after reopen");
            }
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case15: CAS AppendBatch 在 sequence reserve 之前分配节点数组失败。
    // 覆盖 vector::reserve 直接失败和已有部分 QNode 后再失败两条路径；
    // 两者均不消耗序列号，writer admission 必须释放，后续整批从 seq=1 成功。
    // ------------------------------------------------------------------------
    void TestCasAppendBatchPreSequenceAllocationFailureIsRetryable() {
        for (int fail_after : { 0, 2 }) {
            const fs::path dir = Root() /
                (std::string("cas_batch_pre_sequence_alloc_") +
                    std::to_string(fail_after));
            fs::remove_all(dir);
            fs::create_directories(dir);
            const std::string path = (dir / "wal.log").generic_string();

            lsm::WAL::Tuning tuning;
            tuning.cas_leader = true;
            tuning.cas_batch_us = 0;

            const std::vector<lsm::WriteBatch::Entry> entries = {
                { lsm::RecordType::kValue, "batch-a", "value-a" },
                { lsm::RecordType::kValue, "batch-b", "value-b" },
                { lsm::RecordType::kValue, "batch-c", "value-c" }
            };

            {
                lsm::WAL wal(path, true, 1, false, tuning);
                uint64_t failed_first = 99;
                lsm::Status failed_status;
                wal_test_alloc::failure_fired = false;
                wal_test_alloc::aligned_allocation_attempts = 0;
                wal_test_alloc::fail_after = fail_after;
                bool escaped = false;
                try {
                    failed_status = wal.AppendBatch(entries, &failed_first, true);
                }
                catch (...) {
                    escaped = true;
                }
                const bool fired = wal_test_alloc::failure_fired;
                const size_t aligned_attempts = wal_test_alloc::aligned_allocation_attempts;
                wal_test_alloc::fail_after = -1;

                Check(fired,
                    "case15 CAS batch allocation failpoint reached before sequence reservation");
                Check(fail_after == 0 ? aligned_attempts == 0 : aligned_attempts == 1,
                    "case15 partial-node case fails only after one over-aligned QNode was allocated");
                Check(!escaped,
                    "case15 CAS AppendBatch allocation exception is converted to Status");
                Check(!failed_status.ok() && failed_first == 0,
                    "case15 failed CAS batch does not acknowledge or consume a sequence range");

                uint64_t retry_first = 0;
                const lsm::Status retry = wal.AppendBatch(entries, &retry_first, true);
                Check(retry.ok() && retry_first == 1,
                    "case15 retry batch starts at the first unconsumed sequence");
            }

            {
                lsm::WAL reopened(path, true, 1, false, tuning);
                std::vector<lsm::WAL::Record> records;
                const lsm::Status recovered = reopened.Recover(0, &records);
                bool exact = recovered.ok() && records.size() == entries.size();
                for (size_t i = 0; exact && i < entries.size(); ++i) {
                    exact = records[i].sequence == i + 1 &&
                        records[i].key == entries[i].key &&
                        records[i].value == entries[i].value;
                }
                Check(exact,
                    "case15 retry batch recovers as exactly three ordered records");
            }
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case16: WAL v2 sequence zero is reserved and must never be accepted as a
    // valid record. Include a following seq=1 record: the old "last != 0" guard
    // incorrectly treated both as the first record because seq=0 left the
    // sentinel unchanged.
    // ------------------------------------------------------------------------
    void TestZeroSequenceRejected() {
        const fs::path dir = Root() / "zero_sequence";
        fs::remove_all(dir);
        const fs::path wal = dir / "wal.log";
        std::string bytes;
        EncodeV2(&bytes, 0, lsm::ValueType::kValue, Key(0), Val(0));
        EncodeV2(&bytes, 1, lsm::ValueType::kValue, Key(1), Val(1));
        WriteBytes(wal, bytes);

        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> records;
            const auto st = w.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr);
            Check(st.IsCorruption() && records.empty(),
                "case16 tolerate rejects zero sequence before accepting later records");
        }
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> records;
            const auto st = w.Recover(0, &records,
                lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr);
            Check(st.IsCorruption() && records.empty(),
                "case16 absolute rejects zero sequence without modifying the WAL");
        }
        {
            lsm::WAL w(wal.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> records;
            bool stopped = false;
            const auto st = w.Recover(0, &records,
                lsm::WalRecoveryMode::kPointInTime, &stopped);
            Check(st.ok() && stopped && records.empty(),
                "case16 point-in-time stops before the zero-sequence record");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case17: Individual WAL files can each be internally well-formed while their
    // generation order is inconsistent. DB recovery must reject the later
    // generation's regressing sequence instead of treating it as an old duplicate.
    // ------------------------------------------------------------------------
    void TestDbRejectsCrossGenerationSequenceRegression() {
        const fs::path dir = Root() / "db_cross_generation_sequence_regression";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.bg_interval_ms = 50;

        // Create a legacy MANIFEST (without the WAL tracking marker) so this
        // test reaches cross-generation sequence validation rather than the
        // newer tracked-generation inventory gate. The fixture intentionally
        // models a pre-R-13 database with numbered legacy WAL files.
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case17 initialize legacy MANIFEST without WAL tracking");
            Check(!versions.WalTrackingEnabled(),
                "case17 fixture remains in legacy WAL compatibility mode");
        }

        uint64_t base_generation = 0;
        bool found_generation = false;
        for (const auto& entry : fs::directory_iterator(dir)) {
            const std::string name = entry.path().filename().generic_string();
            constexpr const char* prefix = "WAL-";
            constexpr const char* suffix = ".log";
            if (name.rfind(prefix, 0) != 0 ||
                name.size() <= std::strlen(prefix) + std::strlen(suffix) ||
                name.compare(name.size() - std::strlen(suffix), std::strlen(suffix), suffix) != 0)
                continue;
            const std::string number = name.substr(
                std::strlen(prefix), name.size() - std::strlen(prefix) - std::strlen(suffix));
            if (number.find('_') != std::string::npos) continue;
            try {
                const uint64_t generation = std::stoull(number);
                if (!found_generation || generation > base_generation) {
                    base_generation = generation;
                    found_generation = true;
                }
            }
            catch (...) {}
        }
        if (!found_generation) base_generation = 1;
        Check(base_generation < (std::numeric_limits<uint64_t>::max)(),
            "case17 has room for two consecutive WAL generation numbers");
        if (base_generation == (std::numeric_limits<uint64_t>::max)()) return;

        // Remove existing WAL names only; keep LOCK, CURRENT and MANIFEST intact.
        for (const auto& entry : fs::directory_iterator(dir)) {
            const std::string name = entry.path().filename().generic_string();
            if (name == "wal.log" || (name.rfind("WAL-", 0) == 0 &&
                entry.path().extension() == ".log"))
                fs::remove(entry.path());
        }

        // Keep the required legacy replay-floor WAL present and empty so
        // this fixture reaches the intended cross-generation sequence check.
        WriteBytes(dir / "wal.log", "");
        std::string older, newer;
        EncodeV2(&older, 5, lsm::ValueType::kValue, Key(0), Val(0));
        EncodeV2(&newer, 3, lsm::ValueType::kValue, Key(1), Val(1));
        WriteBytes(dir / ("WAL-" + std::to_string(base_generation) + ".log"), older);
        WriteBytes(dir / ("WAL-" + std::to_string(base_generation + 1) + ".log"), newer);

        bool rejected = false;
        try {
            lsm::DB db(opt);
        }
        catch (const std::exception& e) {
            rejected = std::string(e.what()).find(
                "WAL sequence gap, duplicate, or unordered sequence detected during recovery") != std::string::npos;
        }
        Check(rejected,
            "case17 DB rejects cross-generation sequence regression with a recovery error");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case45: sequence allocation is contiguous. A valid CRC and strictly
    // increasing sequence are insufficient when an intermediate WAL record is
    // absent: recovery must not silently accept the resulting sequence hole.
    // Exercise both a single WAL file and a cross-generation boundary.
    // ------------------------------------------------------------------------
    void TestDbRejectsWalSequenceGap() {
        const auto run_case = [](const std::string& suffix, bool split_generation) {
            const fs::path dir = Root() / ("db_wal_sequence_gap_" + suffix);
            fs::remove_all(dir);
            fs::create_directories(dir);
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;

            {
                lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
                Check(versions.Recover().ok(),
                    "case45 initialize legacy MANIFEST without WAL tracking");
                Check(!versions.WalTrackingEnabled(),
                    "case45 fixture remains in legacy WAL compatibility mode");
            }

            // replay floor zero requires the legacy WAL to remain present.
            WriteBytes(dir / "wal.log", "");
            std::string first, later;
            EncodeV2(&first, 1, lsm::ValueType::kValue, Key(0), Val(0));
            EncodeV2(&later, 3, lsm::ValueType::kValue, Key(2), Val(2));
            if (split_generation) {
                WriteBytes(dir / "WAL-100.log", first);
                WriteBytes(dir / "WAL-101.log", later);
            }
            else {
                first.append(later);
                WriteBytes(dir / "WAL-100.log", first);
            }

            bool rejected = false;
            try {
                lsm::DB db(opt);
            }
            catch (const std::exception& e) {
                rejected = std::string(e.what()).find(
                    "WAL sequence gap, duplicate, or unordered sequence") != std::string::npos;
            }
            Check(rejected, split_generation
                ? "case45 DB rejects a sequence hole across WAL generations"
                : "case45 DB rejects a sequence hole within one WAL generation");
            fs::remove_all(dir);
        };

        run_case("single_generation", false);
        run_case("cross_generation", true);
    }

    // ------------------------------------------------------------------------
    // case18: the reserved 56-bit internal-key probe sequence cannot appear in
    // a WAL record even when the outer CRC is valid.
    // ------------------------------------------------------------------------
    void TestInternalKeySequenceSentinelRejected() {
        const fs::path dir = Root() / "internal_key_sequence_sentinel";
        fs::remove_all(dir);
        const fs::path wal_path = dir / "wal.log";
        std::string bytes;
        EncodeV2(&bytes, lsm::kMaxSequenceNumber,
            lsm::ValueType::kValue, Key(0), Val(0));
        WriteBytes(wal_path, bytes);

        for (const auto mode : {
                lsm::WalRecoveryMode::kTolerateCorruptedTail,
                lsm::WalRecoveryMode::kAbsoluteConsistency}) {
            lsm::WAL wal(wal_path.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> records;
            const auto status = wal.Recover(0, &records, mode, nullptr);
            Check(status.IsCorruption() && records.empty(),
                mode == lsm::WalRecoveryMode::kTolerateCorruptedTail
                    ? "case18 tolerate rejects reserved 56-bit sequence sentinel"
                    : "case18 absolute rejects reserved 56-bit sequence sentinel");
        }
        {
            lsm::WAL wal(wal_path.generic_string(), false, 1);
            std::vector<lsm::WAL::Record> records;
            bool stopped = false;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kPointInTime, &stopped);
            Check(status.ok() && stopped && records.empty(),
                "case18 point-in-time stops before reserved 56-bit sequence sentinel");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case22: The uint32 segment index must never wrap to segment zero/base WAL.
    // ------------------------------------------------------------------------
    void TestWalSegmentIndexExhaustionDoesNotWrap() {
        const fs::path dir = Root() / "wal_segment_index_exhaustion";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const std::string active_path =
            (dir / "WAL-778_4294967295.log").generic_string();
        const std::string base_path = (dir / "WAL-778.log").generic_string();

        lsm::WAL::Tuning tuning;
        tuning.bytes_per_sync = 1;  // Force the background seal/fallback path.
        {
            lsm::WAL wal(active_path, false, 1, true, tuning);
            Check(wal.OpenStatus().ok(), "case22 open WAL at maximum uint32 segment index");
            Check(wal.Append("max-index", "value", lsm::RecordType::kValue).ok(),
                "case22 append remains valid at maximum segment index");
            const auto deadline = std::chrono::steady_clock::now() +
                std::chrono::seconds(2);
            while (wal.GetWriteStats().sync_calls == 0 &&
                std::chrono::steady_clock::now() < deadline)
                std::this_thread::yield();
            Check(wal.GetWriteStats().sync_calls > 0,
                "case22 background sync attempted segment exhaustion fallback");
            Check(lsm::FileSystem::Default()->FileExists(base_path).IsNotFound(),
                "case22 segment allocator does not wrap and create the base WAL path");
            std::vector<lsm::WAL::Record> records;
            const lsm::Status recovered = wal.Recover(0, &records);
            Check(recovered.ok() && records.size() == 1 &&
                  records[0].key == "max-index" && records[0].value == "value",
                "case22 maximum-index WAL record remains recoverable");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case21: WAL filenames are canonical identifiers. Numeric aliases (leading
    // zeroes) must be rejected rather than producing duplicate generation/segment
    // identities whose replay order and active append target are ambiguous.
    // ------------------------------------------------------------------------
    void TestNonCanonicalWalNamesRejected() {
        auto create_empty = [](const std::string& path) {
            std::unique_ptr<lsm::WritableFile> file;
            const lsm::Status status =
                lsm::FileSystem::Default()->NewWritableFile(path, &file);
            const std::string message = "case21 create WAL filename fixture " + path;
            Check(status.ok(), message.c_str());
        };
        auto expect_rejected = [&](const char* name, const char* alias) {
            const fs::path dir = Root() / name;
            fs::remove_all(dir);
            fs::create_directories(dir);
            create_empty((dir / "WAL-1.log").generic_string());
            create_empty((dir / alias).generic_string());

            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = true;
            bool rejected = false;
            std::string message;
            try {
                lsm::DB db(opt);
            }
            catch (const std::exception& e) {
                rejected = true;
                message = e.what();
            }
            const std::string check_message =
                std::string("case21 reject ambiguous WAL alias ") + alias;
            Check(rejected && message.find("malformed WAL segment filename") != std::string::npos,
                check_message.c_str());
            fs::remove_all(dir);
        };
        expect_rejected("wal_generation_alias", "WAL-01.log");
        expect_rejected("wal_segment_alias", "WAL-1_01.log");
    }

    // ------------------------------------------------------------------------
    // case20: the legacy no-argument Reset has no transaction anchor and must
    // reject before deleting any old or active WAL segment.
    // ------------------------------------------------------------------------
    void TestNoArgumentResetFailsClosedPreservingSegments() {
        const fs::path dir = Root() / "reset_segment_delete_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const std::string base_path = (dir / "WAL-777.log").generic_string();
        const std::string active_path = (dir / "WAL-777_1.log").generic_string();

        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride fs_override(&injected);
        {
            lsm::WAL base(base_path, false, 1);
            Check(base.Append("old-segment", "must-not-be-resurrected",
                lsm::RecordType::kValue).ok(),
                "case20 create valid record in older WAL segment");
        }
        {
            lsm::WAL active(active_path, false, 2);
            Check(active.Append("active-segment", "active-value",
                lsm::RecordType::kValue).ok(),
                "case20 create active WAL segment");

            plan->Arm(test::FaultPoint::kDeleteFile, base_path,
                test::FaultAction::kError);
            const lsm::Status reset = active.RetireGeneration(nullptr, nullptr);
            Check(!reset.ok() && reset.code() == lsm::Code::kInvalidArgument,
                "case20 no-argument Reset fails closed without a generation commit anchor");
            Check(plan->IsArmed(),
                "case20 delete fault remains armed because Reset performs no destructive I/O");
            Check(lsm::FileSystem::Default()->FileExists(base_path).ok() &&
                lsm::FileSystem::Default()->FileExists(active_path).ok(),
                "case20 rejected Reset preserves both old and active WAL segments");
            Check(active.Append("after-reset", "still-accepted",
                lsm::RecordType::kValue).ok(),
                "case20 rejected Reset leaves the active WAL writable");

            {
                lsm::WAL old_reader(base_path, false, 1);
                std::vector<lsm::WAL::Record> records;
                const lsm::Status recovered = old_reader.Recover(0, &records);
                Check(recovered.ok() && records.size() == 1 &&
                    records[0].key == "old-segment" &&
                    records[0].value == "must-not-be-resurrected",
                    "case20 old segment remains readable after rejected Reset");
            }
            std::vector<lsm::WAL::Record> active_records;
            const lsm::Status active_recovered = active.Recover(0, &active_records);
            Check(active_recovered.ok() && active_records.size() == 2 &&
                active_records[0].key == "active-segment" &&
                active_records[1].key == "after-reset",
                "case20 active segment retains records across rejected Reset");
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case19: A DB must accept the last assignable 56-bit sequence, persist it
    // through SST/internal-key encoding, and reject the reserved probe sentinel.
    // The exact boundary value must remain readable after reopening.
    // ------------------------------------------------------------------------
    void TestLastAssignableSequenceSurvivesFlushAndReopen() {
        const fs::path dir = Root() / "last_assignable_sequence";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;
        opt.level0_trigger = 16;
        opt.bg_interval_ms = 60000;

        // Seed the database and flush once so CURRENT, MANIFEST, the active WAL
        // generation and an SST are all real. Then move the durable watermark
        // one sequence before the last assignable value.
        {
            lsm::DB db(opt);
            Check(db.Put("seed", "seed-value").ok(), "case19 seed Put");
            Check(db.Flush().ok(), "case19 seed Flush");
        }

        lsm::VersionEdit watermark;
        watermark.SetLastSequence(lsm::kMaxAssignableSequenceNumber - 1);
        std::string manifest_name = ReadBytes(dir / "CURRENT");
        while (!manifest_name.empty() &&
            (manifest_name.back() == '\n' || manifest_name.back() == '\r'))
            manifest_name.pop_back();
        const fs::path manifest_path = dir / manifest_name;
        const std::string record = EncodeManifestV2(watermark);
        const std::string manifest_before = ReadBytes(manifest_path);
        {
            std::ofstream append(manifest_path, std::ios::binary | std::ios::app);
            append.write(record.data(), static_cast<std::streamsize>(record.size()));
        }
        const std::string manifest_after = ReadBytes(manifest_path);
        Check(manifest_after.size() == manifest_before.size() + record.size() &&
              manifest_after.compare(manifest_before.size(), record.size(), record) == 0,
            "case19 complete CRC-valid MANIFEST watermark record appended");

        {
            lsm::DB db(opt);
            std::string value;
            Check(db.Put("last-valid", "maximum-persistable").ok(),
                "case19 DB accepts the last assignable sequence");
            const lsm::Status exhausted = db.Put("past-end", "must-not-append");
            Check(!exhausted.ok(),
                "case19 DB rejects the reserved 56-bit read-probe sentinel");
            Check(db.Flush().ok(),
                "case19 Flush persists the final assignable sequence without overflow");
            Check(db.Get("last-valid", &value).ok() && value == "maximum-persistable",
                "case19 final internal-key sequence is visible before reopen");
        }
        {
            lsm::DB reopened(opt);
            std::string value;
            Check(reopened.Get("last-valid", &value).ok() &&
                  value == "maximum-persistable",
                "case19 final 56-bit sequence survives SST recovery");
            Check(reopened.Get("past-end", &value).IsNotFound(),
                "case19 rejected sentinel write is absent after reopen");
            Check(reopened.Get("seed", &value).ok() && value == "seed-value",
                "case19 earlier SST data remains intact at sequence exhaustion");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case24: the disabled no-argument Reset must not attempt directory mutation.
    // ------------------------------------------------------------------------
    void TestNoArgumentResetDoesNotAttemptDirectorySync() {
        const fs::path dir = Root() / "reset_directory_sync_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const std::string base_path = (dir / "WAL-780.log").generic_string();
        const std::string active_path = (dir / "WAL-780_1.log").generic_string();

        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride fs_override(&injected);
        {
            lsm::WAL base(base_path, false, 1);
            Check(base.Append("old", "old-value", lsm::RecordType::kValue).ok(),
                "case24 create older WAL segment");
        }
        {
            lsm::WAL active(active_path, false, 2);
            Check(active.Append("active", "active-value", lsm::RecordType::kValue).ok(),
                "case24 create active WAL segment");
            plan->Arm(test::FaultPoint::kSyncDir, dir.generic_string(),
                test::FaultAction::kError);
            const lsm::Status reset = active.RetireGeneration(nullptr, nullptr);
            Check(!reset.ok() && reset.code() == lsm::Code::kInvalidArgument,
                "case24 no-argument Reset fails closed before directory operations");
            Check(plan->IsArmed(),
                "case24 directory-sync fault remains armed because Reset is a no-op");
            Check(lsm::FileSystem::Default()->FileExists(base_path).ok() &&
                lsm::FileSystem::Default()->FileExists(active_path).ok(),
                "case24 rejected Reset preserves all existing segment paths");
            Check(active.Append("after", "still-writable",
                lsm::RecordType::kValue).ok(),
                "case24 rejected Reset does not poison the active WAL");
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case23: while background segment preparation and writes run, the legacy
    // no-argument Reset must reject without deleting any published segment.
    // ------------------------------------------------------------------------
    void TestNoArgumentResetFailsClosedDuringSegmentPreparation() {
        const fs::path dir = Root() / "reset_segment_preparation_race";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const std::string wal_path = (dir / "WAL-779.log").generic_string();

        lsm::WAL::Tuning tuning;
        tuning.bytes_per_sync = 1;
        std::atomic<int> appended{ 0 };
        std::atomic<int> write_errors{ 0 };
        std::atomic<int> reset_rejections{ 0 };
        {
            lsm::WAL wal(wal_path, false, 1, true, tuning);
            Check(wal.OpenStatus().ok(), "case23 open segmented WAL");
            const auto prepare_deadline = std::chrono::steady_clock::now() +
                std::chrono::seconds(2);
            while (wal.GetWriteStats().segment_dirs == 0 &&
                std::chrono::steady_clock::now() < prepare_deadline)
                std::this_thread::yield();
            Check(wal.GetWriteStats().segment_dirs > 0,
                "case23 background thread prepared initial WAL segments");

            std::atomic<bool> writer_done{ false };
            std::thread writer([&] {
                for (int i = 0; i < 1200; ++i) {
                    const std::string key = "race-" + std::to_string(i);
                    const lsm::Status status = wal.Append(
                        key, "payload-" + std::to_string(i),
                        lsm::RecordType::kValue);
                    if (!status.ok()) write_errors.fetch_add(1, std::memory_order_relaxed);
                    else appended.fetch_add(1, std::memory_order_release);
                    if ((i & 7) == 0) std::this_thread::yield();
                }
                writer_done.store(true, std::memory_order_release);
            });

            std::thread resetter([&] {
                for (int i = 1; i <= 8; ++i) {
                    const int target = i * 40;
                    while (appended.load(std::memory_order_acquire) < target &&
                        !writer_done.load(std::memory_order_acquire))
                        std::this_thread::yield();
                    const lsm::Status status = wal.RetireGeneration(nullptr, nullptr);
                    if (!status.ok() && status.code() == lsm::Code::kInvalidArgument)
                        reset_rejections.fetch_add(1, std::memory_order_relaxed);
                }
            });

            writer.join();
            resetter.join();
            Check(write_errors.load(std::memory_order_relaxed) == 0,
                "case23 concurrent appends complete without WAL errors");
            Check(reset_rejections.load(std::memory_order_relaxed) == 8,
                "case23 all concurrent Reset attempts reject without changing WAL state");
            Check(wal.BytesWritten() > 0,
                "case23 rejected Reset attempts do not clear the WAL byte counter");
            Check(wal.Append("after-reset", "stable",
                lsm::RecordType::kValue, nullptr, true).ok(),
                "case23 WAL remains writable after rejected Reset attempts");
            Check(wal.StopAndSync().ok(),
                "case23 background sync drains before recovery verification");

            std::vector<lsm::WAL::Record> all_records;
            for (const auto& entry : fs::directory_iterator(dir)) {
                const std::string name = entry.path().filename().string();
                if (name.rfind("WAL-779", 0) != 0 || entry.path().extension() != ".log")
                    continue;
                lsm::WAL reader(entry.path().generic_string(), false, 1,
                    false, lsm::WAL::Tuning{}, true);
                std::vector<lsm::WAL::Record> segment_records;
                const lsm::Status status = reader.Recover(0, &segment_records,
                    lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr, true);
                Check(status.ok(), "case23 every retained WAL segment remains readable");
                all_records.insert(all_records.end(),
                    segment_records.begin(), segment_records.end());
            }
            std::sort(all_records.begin(), all_records.end(),
                [](const lsm::WAL::Record& a, const lsm::WAL::Record& b) {
                    return a.sequence < b.sequence;
                });
            Check(all_records.size() == 1201,
                "case23 rejected Reset preserves all 1200 writes and the final synced write");
            for (size_t i = 0; i < all_records.size(); ++i)
                Check(all_records[i].sequence == i + 1,
                    "case23 retained segment sequence history has no gaps or duplicates");
            if (!all_records.empty())
                Check(all_records.back().key == "after-reset" &&
                    all_records.back().value == "stable",
                    "case23 final record remains the last recoverable write");
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case25: A missing middle segment can hide acknowledged records while
    // later segment sequence numbers still increase. Recovery must fail closed.
    // ------------------------------------------------------------------------
    void TestDbRejectsMissingMiddleWalSegment() {
        const fs::path dir = Root() / "missing_middle_wal_segment";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.wal_bytes_per_sync = 1;
        opt.write_buffer_bytes = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 1024ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;
        opt.level0_trigger = 100000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            Check(db.Put("seed", "seed-value").ok(),
                "case25 seed initial WAL generation");
            Check(db.Flush().ok(),
                "case25 flush seed and establish MANIFEST replay floor");
        }

        uint64_t generation = 0;
        std::vector<uint64_t> durable_sizes;
        std::vector<std::string> segment_bytes(3);
        EncodeV2(&segment_bytes[0], 2, lsm::ValueType::kValue, "segment-0", "value-0");
        EncodeV2(&segment_bytes[1], 3, lsm::ValueType::kValue, "segment-1", "value-1");
        EncodeV2(&segment_bytes[2], 4, lsm::ValueType::kValue, "segment-2", "value-2");
        {
            lsm::VersionSet versions(opt.db_path, opt, nullptr);
            Check(versions.Recover().ok() && versions.WalTrackingEnabled(),
                "case25 recover tracked MANIFEST before WAL segment injection");
            const lsm::Status created = CreateTrackedWalSegmentsForTest(
                versions, dir, segment_bytes, {2, 3, 4}, &generation, &durable_sizes);
            Check(created.ok() && generation != 0 && durable_sizes.size() == 3,
                "case25 create three contiguous MANIFEST-tracked durable WAL segments");
        }

        const fs::path active_base =
            dir / ("WAL-" + std::to_string(generation) + ".log");
        const fs::path segment1 = dir /
            ("WAL-" + std::to_string(generation) + "_1.log");
        const fs::path segment2 = dir /
            ("WAL-" + std::to_string(generation) + "_2.log");
        std::error_code size_error;
        const bool segments_nonempty = fs::exists(active_base) &&
            fs::exists(segment1) && fs::exists(segment2) &&
            fs::file_size(active_base, size_error) > 0 && !size_error &&
            fs::file_size(segment1, size_error) > 0 && !size_error &&
            fs::file_size(segment2, size_error) > 0 && !size_error;
        Check(segments_nonempty,
            "case25 fixture contains nonempty consecutive segments 0, 1, and 2");

        if (segments_nonempty) {
            lsm::WAL segment_reader(segment1.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> middle_records;
            const lsm::Status read_status = segment_reader.Recover(0,
                &middle_records, lsm::WalRecoveryMode::kAbsoluteConsistency,
                nullptr, true);
            Check(read_status.ok() && middle_records.size() == 1 &&
                middle_records[0].sequence == 3 &&
                fs::file_size(segment1) == durable_sizes[1],
                "case25 middle segment contains one complete MANIFEST-durable record");
            const lsm::Status removed =
                lsm::FileSystem::Default()->DeleteFile(segment1.generic_string());
            Check(removed.ok(), "case25 remove the middle WAL segment");

            bool rejected = false;
            std::string message;
            try {
                lsm::DB reopened(opt);
            }
            catch (const std::exception& e) {
                rejected = true;
                message = e.what();
            }
            if (!rejected || message.find("missing") == std::string::npos ||
                message.find("segment") == std::string::npos)
                std::printf("[ INFO ] case25 unexpected recovery result: %s\n", message.c_str());
            Check(rejected && message.find("missing") != std::string::npos &&
                message.find("segment") != std::string::npos,
                "case25 recovery rejects a MANIFEST-published generation with a missing segment");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case51: Losing the highest MANIFEST-published WAL segment is corruption,
    // even when every lower segment is present and sequence numbers are monotonic.
    // ------------------------------------------------------------------------
    void TestDbRejectsMissingHighestWalSegment() {
        const fs::path dir = Root() / "missing_highest_wal_segment";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.wal_bytes_per_sync = 1;
        opt.write_buffer_bytes = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 1024ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;
        opt.level0_trigger = 100000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            Check(db.Put("seed", "seed-value").ok(),
                "case51 seed initial WAL generation");
            Check(db.Flush().ok(),
                "case51 flush seed and establish MANIFEST replay floor");
        }

        uint64_t generation = 0;
        std::vector<uint64_t> durable_sizes;
        std::vector<std::string> segment_bytes(2);
        EncodeV2(&segment_bytes[0], 2, lsm::ValueType::kValue,
            "highest-segment-0", "value-0");
        EncodeV2(&segment_bytes[1], 3, lsm::ValueType::kValue,
            "highest-segment-1", "value-1");
        {
            lsm::VersionSet versions(opt.db_path, opt, nullptr);
            Check(versions.Recover().ok() && versions.WalTrackingEnabled(),
                "case51 recover tracked MANIFEST before WAL segment injection");
            const lsm::Status created = CreateTrackedWalSegmentsForTest(
                versions, dir, segment_bytes, {2, 3}, &generation, &durable_sizes);
            Check(created.ok() && generation != 0 && durable_sizes.size() == 2,
                "case51 create two contiguous MANIFEST-tracked durable WAL segments");
            if (created.ok()) {
                const auto states = versions.WalGenerations();
                const auto found = states.find(generation);
                Check(found != states.end() && !found->second.obsolete &&
                    found->second.highest_segment == 1,
                    "case51 MANIFEST high-water mark includes the highest segment");
            }
        }

        const fs::path active_base =
            dir / ("WAL-" + std::to_string(generation) + ".log");
        const fs::path highest = dir /
            ("WAL-" + std::to_string(generation) + "_1.log");
        std::error_code size_error;
        const bool fixture_ok = fs::exists(active_base) && fs::exists(highest) &&
            fs::file_size(active_base, size_error) > 0 && !size_error &&
            fs::file_size(highest, size_error) > 0 && !size_error;
        Check(fixture_ok,
            "case51 fixture contains nonempty segments 0 and highest segment 1");

        if (fixture_ok) {
            lsm::WAL reader(highest.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            const auto read = reader.Recover(0, &records,
                lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true);
            Check(read.ok() && records.size() == 1 &&
                records.front().sequence == 3 &&
                fs::file_size(highest) == durable_sizes[1],
                "case51 highest segment contains one complete MANIFEST-durable record");

            const auto removed =
                lsm::FileSystem::Default()->DeleteFile(highest.generic_string());
            Check(removed.ok(), "case51 remove only the highest published WAL segment");

            bool rejected = false;
            std::string message;
            try {
                lsm::DB reopened(opt);
            }
            catch (const std::exception& e) {
                rejected = true;
                message = e.what();
            }
            Check(rejected && message.find("published segment") != std::string::npos,
                "case51 recovery rejects a missing highest MANIFEST-published segment");
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case33: a tail tear is tolerable only in the final nonempty WAL file.
    // Earlier sealed segments must be complete before later records can exist.
    // ------------------------------------------------------------------------
    void TestDbRejectsTornNonFinalWalSegment() {
        const fs::path dir = Root() / "torn_nonfinal_wal_segment";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.wal_bytes_per_sync = 0;
        opt.write_buffer_bytes = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 1024ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;
        opt.level0_trigger = 100000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            Check(db.Put("seed", "seed-value").ok(),
                "case33 seed initial WAL generation");
            Check(db.Flush().ok(),
                "case33 flush seed and establish MANIFEST replay floor");
        }

        uint64_t generation = 0;
        std::vector<uint64_t> durable_sizes;
        {
            lsm::VersionSet versions(opt.db_path, opt, nullptr);
            Check(versions.Recover().ok() && versions.WalTrackingEnabled(),
                "case33 recover tracked MANIFEST before constructing WAL fixture");
            std::vector<std::string> segment_bytes(3);
            EncodeV2(&segment_bytes[0], 2, lsm::ValueType::kValue, "segment-0", "value-0");
            EncodeV2(&segment_bytes[1], 3, lsm::ValueType::kValue, "segment-1", "value-1");
            EncodeV2(&segment_bytes[2], 4, lsm::ValueType::kValue, "segment-2", "value-2");
            const lsm::Status created = CreateTrackedWalSegmentsForTest(
                versions, dir, segment_bytes, {2, 3, 4}, &generation, &durable_sizes);
            Check(created.ok() && generation != 0 && durable_sizes.size() == 3,
                "case33 create three synced segments and commit each MANIFEST boundary");
        }

        const fs::path segment0 =
            dir / ("WAL-" + std::to_string(generation) + ".log");
        const fs::path segment1 = dir /
            ("WAL-" + std::to_string(generation) + "_1.log");
        const fs::path segment2 = dir /
            ("WAL-" + std::to_string(generation) + "_2.log");
        const bool segments_nonempty = generation != 0 && durable_sizes.size() == 3 &&
            fs::exists(segment0) && fs::exists(segment1) && fs::exists(segment2) &&
            fs::file_size(segment0) == durable_sizes[0] &&
            fs::file_size(segment1) == durable_sizes[1] &&
            fs::file_size(segment2) == durable_sizes[2];
        Check(segments_nonempty,
            "case33 fixture contains three nonempty segments at their committed durable lengths");

        if (segments_nonempty) {
            std::unique_ptr<lsm::WritableFile> tail_file;
            lsm::Status tail_status = lsm::FileSystem::Default()->NewAppendableFile(
                segment0.generic_string(), &tail_file);
            const std::string torn_header("\x01\x02", 2);
            if (tail_status.ok()) tail_status = tail_file->Append(lsm::Slice(torn_header));
            tail_file.reset(); // deliberately do not Sync the partial tail
            Check(tail_status.ok(), "case33 append an unconfirmed partial header to segment zero");
            const uint64_t damaged_size = fs::file_size(segment0);
            Check(damaged_size == durable_sizes[0] + torn_header.size(),
                "case33 partial tail lies beyond the last durable MANIFEST boundary");

            bool rejected = false;
            std::string message;
            try {
                lsm::DB reopened(opt); // Earlier non-final segment corruption must fail closed.
            }
            catch (const std::exception& e) {
                rejected = true;
                message = e.what();
            }
            if (!rejected || message.find("WAL tail is incomplete") == std::string::npos)
                std::printf("[ INFO ] case33 unexpected recovery result: %s\n", message.c_str());
            Check(rejected && message.find("WAL tail is incomplete") != std::string::npos,
                "case33 recovery rejects an unconfirmed torn tail before later nonempty segments");
            Check(fs::file_size(segment0) == damaged_size,
                "case33 failed recovery leaves the damaged segment untouched for diagnosis");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case26: NewAppendableFile must preserve WritableFile::AppendAt's absolute
    // offset semantics. Linux pwrite on an O_APPEND fd otherwise writes at EOF.
    // ------------------------------------------------------------------------
    void TestAppendAtOnAppendableFileHonorsOffset() {
        const fs::path dir = Root() / "appendable_append_at";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const std::string path = (dir / "append.log").generic_string();
        auto* filesystem = lsm::FileSystem::Default();

        {
            std::unique_ptr<lsm::WritableFile> file;
            lsm::Status status = filesystem->NewWritableFile(path, &file);
            Check(status.ok(), "case26 create initial file");
            if (status.ok()) {
                status = file->Append(lsm::Slice("abcdef"));
                Check(status.ok(), "case26 write initial contents");
                if (status.ok()) Check(file->Sync().ok(), "case26 sync initial contents");
            }
        }
        {
            std::unique_ptr<lsm::WritableFile> file;
            lsm::Status status = filesystem->NewAppendableFile(path, &file);
            Check(status.ok(), "case26 reopen with NewAppendableFile");
            if (status.ok()) {
                status = file->AppendAt(lsm::Slice("XY"), 2);
                Check(status.ok(), "case26 overwrite at explicit offset");
                if (status.ok()) {
                    status = file->Append(lsm::Slice("!"));
                    Check(status.ok(), "case26 Append still uses logical end after overwrite");
                }
                if (status.ok()) Check(file->Sync().ok(), "case26 sync appendable file");
            }
        }
        Check(ReadBytes(path) == "abXYef!",
            "case26 explicit AppendAt offset is honored and logical append end is preserved");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case27: Reset may be called on a WAL reopened at a nonzero segment.
    // It must recreate segment zero, not leave a generation starting at _N.
    // ------------------------------------------------------------------------
    void TestNoArgumentResetFromNonzeroSegmentFailsClosed() {
        const fs::path dir = Root() / "reset_from_nonzero_segment";
        fs::remove_all(dir);
        const fs::path standalone = dir / "standalone";
        fs::create_directories(standalone);

        const std::string stem = (standalone / "WAL-900").generic_string();
        const std::string base_path = stem + ".log";
        const std::string active_path = stem + "_1.log";
        {
            lsm::WAL base(base_path, false, 2);
            Check(base.OpenStatus().ok(), "case27 create standalone segment zero");
            Check(base.Append("old-base", "must-be-preserved",
                lsm::RecordType::kValue).ok(),
                "case27 create segment-zero record");
        }
        {
            lsm::WAL active(active_path, false, 3);
            Check(active.OpenStatus().ok(),
                "case27 reopen standalone WAL directly from nonzero active segment");
            Check(active.Append("old-active", "must-be-preserved",
                lsm::RecordType::kValue).ok(),
                "case27 create nonzero-segment record");
            const lsm::Status reset = active.RetireGeneration(nullptr, nullptr);
            Check(!reset.ok() && reset.code() == lsm::Code::kInvalidArgument,
                "case27 nonzero-segment Reset rejects without an external generation anchor");
            Check(lsm::FileSystem::Default()->FileExists(base_path).ok() &&
                lsm::FileSystem::Default()->FileExists(active_path).ok(),
                "case27 rejected Reset preserves both canonical and active segment files");
            Check(active.Append("after-reset", "still-same-generation",
                lsm::RecordType::kValue, nullptr, true).ok(),
                "case27 append continues on the existing nonzero segment");
            std::vector<lsm::WAL::Record> active_records;
            const lsm::Status recovered = active.Recover(0, &active_records);
            Check(recovered.ok() && active_records.size() == 2 &&
                active_records[0].key == "old-active" &&
                active_records[1].key == "after-reset",
                "case27 active segment records remain intact after rejected Reset");
            {
                lsm::WAL base_reader(base_path, false, 1);
                std::vector<lsm::WAL::Record> base_records;
                const lsm::Status base_status = base_reader.Recover(0, &base_records);
                Check(base_status.ok() && base_records.size() == 1 &&
                    base_records[0].key == "old-base",
                    "case27 canonical segment-zero record remains intact");
            }
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case28: A failed active WAL open must not start background segment creation.
    // ------------------------------------------------------------------------
    void TestFailedActiveWalOpenDoesNotPrecreateSegments() {
        const fs::path dir = Root() / "failed_active_wal_open";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const fs::path base_path = dir / "WAL-781.log";
        // Make the active path a directory so NewAppendableFile deterministically
        // fails on both POSIX and Windows, while sibling segment paths remain free.
        fs::create_directories(base_path);
        const fs::path segment1 = dir / "WAL-781_1.log";

        lsm::WAL::Tuning tuning;
        tuning.bytes_per_sync = 1;
        {
            lsm::WAL wal(base_path.generic_string(), false, 1, true, tuning);
            Check(!wal.OpenStatus().ok(),
                "case28 active WAL open fails on a directory path");
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        Check(!fs::exists(segment1),
            "case28 failed active open does not create segment 1 in the background");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case30: LogNumber==0 means the legacy wal.log is still required. A newer
    // numbered WAL can begin at a later sequence, so replaying it alone would
    // silently skip acknowledged records from the legacy generation.
    // ------------------------------------------------------------------------
    void TestDbRejectsMissingLegacyWalWithLaterGenerationPresent() {
        const fs::path dir = Root() / "missing_legacy_wal_with_later_generation";
        fs::remove_all(dir);
        fs::create_directories(dir);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;
        opt.bg_interval_ms = 50;

        // Establish a legacy MANIFEST with replay floor zero and no R-13
        // tracking marker. This fixture tests the historical wal.log dependency,
        // not rejection of an untracked new-format generation.
        {
            lsm::VersionSet legacy_versions(dir.generic_string(), opt, nullptr);
            Check(legacy_versions.Recover().ok(),
                "case30 initialize legacy MANIFEST without WAL tracking");
            Check(!legacy_versions.WalTrackingEnabled(),
                "case30 fixture retains legacy replay-floor semantics");
        }

        const std::string legacy_path = (dir / "wal.log").generic_string();
        const std::string later_path = (dir / "WAL-900.log").generic_string();
        uint64_t legacy_sequence = 0;
        uint64_t later_sequence = 0;
        {
            lsm::WAL legacy(legacy_path, true, 1);
            Check(legacy.OpenStatus().ok(), "case30 create legacy WAL");
            Check(legacy.Append("legacy-only", "must-not-be-lost",
                lsm::RecordType::kValue, &legacy_sequence).ok(),
                "case30 append first acknowledged legacy record");
        }
        {
            lsm::WAL later(later_path, true, 2);
            Check(later.OpenStatus().ok(), "case30 create later numbered WAL");
            Check(later.Append("later-record", "later-value",
                lsm::RecordType::kValue, &later_sequence).ok(),
                "case30 append later-generation record");
        }
        Check(legacy_sequence == 1 && later_sequence == 2,
            "case30 fixture has increasing sequence numbers across generations");

        const lsm::Status removed =
            lsm::FileSystem::Default()->DeleteFile(legacy_path);
        Check(removed.ok(), "case30 remove required legacy WAL while later WAL remains");

        bool rejected = false;
        std::string message;
        try {
            lsm::DB reopened(opt);
            std::string value;
            const bool legacy_lost =
                reopened.Get("legacy-only", &value).IsNotFound();
            const bool later_found =
                reopened.Get("later-record", &value).ok() && value == "later-value";
            Check(!legacy_lost,
                "case30 recovery must never silently omit legacy acknowledged data");
            Check(later_found,
                "case30 later numbered WAL record remains independently readable");
        }
        catch (const std::exception& e) {
            rejected = true;
            message = e.what();
        }
        Check(rejected && message.find("legacy WAL") != std::string::npos,
            "case30 recovery rejects missing legacy replay-floor WAL");
        fs::remove_all(dir);
    }

    // case31: an exception escaping SyncLoop must still run FinalSync before
    // the WAL object closes, preserving budget-mode writes on orderly shutdown.
    void TestSyncLoopExceptionStillFinalSyncs() {
        const fs::path dir = Root() / "sync_loop_exception_final_sync";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const std::string wal_path = (dir / "WAL-780.log").generic_string();

        lsm::WAL::Tuning tuning;
        tuning.sync_interval_us = 1000000;
        {
            lsm::WAL wal(wal_path, false, 1, true, tuning);
            Check(wal.OpenStatus().ok(), "case31 open budget-mode WAL");
            Check(wal.Append("exception-final-sync", "preserved",
                lsm::RecordType::kValue).ok(),
                "case31 append accepted record before injected sync-loop exception");
            wal.FailSyncLoopForTesting();

            const auto deadline = std::chrono::steady_clock::now() +
                std::chrono::seconds(2);
            while (!wal.SyncThreadFailedForTesting() &&
                std::chrono::steady_clock::now() < deadline)
                std::this_thread::yield();
            Check(wal.SyncThreadFailedForTesting(),
                "case31 injected exception is caught by the sync thread wrapper");
            while (wal.GetWriteStats().sync_calls == 0 &&
                std::chrono::steady_clock::now() < deadline)
                std::this_thread::yield();
            Check(wal.GetWriteStats().sync_calls > 0,
                "case31 exception exit executes final file Sync");
            const lsm::Status stop_status = wal.StopAndSync();
            Check(!stop_status.ok(),
                "case31 StopAndSync exposes the sticky sync-loop failure");
            Check(!wal.Append("after-stop", "must-fail",
                lsm::RecordType::kValue).ok(),
                "case31 appends fail after the background durability worker exits");
        }

        {
            lsm::WAL recovered(wal_path, false, 1);
            std::vector<lsm::WAL::Record> records;
            const lsm::Status status = recovered.Recover(0, &records);
            Check(status.ok() && records.size() == 1 &&
                records[0].key == "exception-final-sync" &&
                records[0].value == "preserved",
                "case31 final-synced record survives WAL reopen and recovery");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case32: DB rotation must observe the old WAL's final background Sync
    // status instead of silently destroying the only object that owns it.
    // ------------------------------------------------------------------------
    void TestDbRotationChecksOldWalFinalSync() {
        const fs::path dir = Root() / "db_rotation_old_wal_sync_status";
        fs::remove_all(dir);
        fs::create_directories(dir);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 1000000;
        opt.wal_bytes_per_sync = 0;
        opt.memtable_entries = 100000;
        opt.bg_interval_ms = 60000;

        {
            lsm::DB db(opt);
            Check(db.Put("before-rotation", "durable-value").ok(),
                "case32 write value to old budget-mode WAL");
            db.FailActiveWalSyncLoopForTesting();

            const lsm::Status flush_status = db.Flush();
            Check(!flush_status.ok(),
                "case32 rotation fails closed when old WAL final Sync status is an error");
            Check(!db.Put("after-rotation-failure", "must-not-acknowledge").ok(),
                "case32 DB rejects later writes after failed old-WAL shutdown");
        }

        {
            lsm::DB reopened(opt);
            std::string value;
            const lsm::Status status = reopened.Get("before-rotation", &value);
            Check(status.ok() && value == "durable-value",
                "case32 old WAL record remains recoverable after failed rotation");
            Check(reopened.Get("after-rotation-failure", &value).IsNotFound(),
                "case32 rejected post-failure write is absent after reopen");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case34: A fresh empty DB has no WAL bytes to replay. Recovery must not
    // probe a fabricated wal.log before the active WAL is created below.
    // ------------------------------------------------------------------------
    void TestFreshEmptyDatabaseSkipsSyntheticWalProbe() {
        const fs::path dir = Root() / "fresh_empty_skips_synthetic_wal";
        fs::remove_all(dir);
        fs::create_directories(dir);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_entries = 100000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            bool tracked_base_wal_exists = false;
            for (const auto& entry : fs::directory_iterator(dir)) {
                const std::string name = entry.path().filename().string();
                if (name.rfind("WAL-", 0) == 0 &&
                    entry.path().extension() == ".log" &&
                    name.find('_') == std::string::npos) {
                    tracked_base_wal_exists = true;
                    break;
                }
            }
            Check(tracked_base_wal_exists,
                "case34 active MANIFEST-tracked WAL generation is created after empty recovery");
            Check(!fs::exists(dir / "wal.log"),
                "case34 fresh tracked DB does not fabricate a legacy wal.log");
            Check(db.Put("fresh-key", "fresh-value").ok(),
                "case34 first write succeeds on a new empty database");
            Check(db.Flush().ok(),
                "case34 first write flushes and advances the WAL replay floor");
        }
        {
            lsm::DB reopened(opt);
            std::string value;
            const lsm::Status status = reopened.Get("fresh-key", &value);
            Check(status.ok() && value == "fresh-value",
                "case34 first write survives reopen after initial WAL generation rotation");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case35: MANIFEST durable boundary is an exact complete-record prefix.
    // Damage/truncation inside the confirmed prefix is fatal; an incomplete
    // unconfirmed tail after the boundary remains tolerable under the default mode.
    // ------------------------------------------------------------------------
    void TestManifestDurableBoundaryConstrainsWalRecovery() {
        const fs::path dir = Root() / "manifest_durable_boundary";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const fs::path wal_path = dir / "WAL-901.log";
        std::string first;
        EncodeV2(&first, 1, lsm::ValueType::kValue, Key(0), Val(0));
        std::string complete = first;
        EncodeV2(&complete, 2, lsm::ValueType::kValue, Key(1), Val(1));
        const uint64_t durable_size = first.size();
        WriteBytes(wal_path, complete);

        {
            lsm::WAL wal(wal_path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr, true,
                durable_size, 1);
            if (!status.ok() || records.size() != 2) {
                std::fprintf(stderr,
                    "[case35 diagnostic] status=%s records=%zu durable_size=%llu file_size=%zu\\n",
                    status.ToString().c_str(), records.size(),
                    static_cast<unsigned long long>(durable_size), complete.size());
            }
            Check(status.ok() && records.size() == 2,
                "case35 valid confirmed prefix and complete unconfirmed record replay");
        }
        {
            lsm::WAL wal(wal_path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr, true,
                durable_size, 0);
            Check(status.IsCorruption(),
                "case35 nonempty durable byte boundary without last_sequence is rejected");
        }

        std::string corrupted = complete;
        corrupted[8] = static_cast<char>(corrupted[8] ^ 0x80);
        WriteBytes(wal_path, corrupted);
        {
            lsm::WAL wal(wal_path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr, true,
                durable_size, 1);
            Check(status.IsCorruption(),
                "case35 CRC damage inside confirmed durable prefix is fatal");
        }

        WriteBytes(wal_path, first.substr(0, first.size() - 1));
        {
            lsm::WAL wal(wal_path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr, true,
                durable_size, 1);
            Check(status.IsCorruption(),
                "case35 file shorter than confirmed durable prefix is fatal");
        }

        WriteBytes(wal_path, first + std::string("\\x01\\x02\\x03", 3));
        {
            lsm::WAL wal(wal_path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            bool stopped = false;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, &stopped, true,
                durable_size, 1);
            Check(status.ok() && stopped && records.size() == 1 &&
                records[0].sequence == 1,
                "case35 incomplete tail beyond durable boundary is tolerated read-only");
            Check(ReadBytes(wal_path) == first + std::string("\\x01\\x02\\x03", 3),
                "case35 read-only recovery leaves unconfirmed tail bytes unchanged");
        }

        {
            lsm::WAL wal(wal_path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr, true,
                durable_size - 1, 1);
            Check(status.IsCorruption(),
                "case35 durable boundary splitting a WAL record is rejected");
        }
        for (uint64_t split = 1; split < durable_size; ++split) {
            lsm::WAL wal(wal_path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr, true,
                split, 1);
            Check(status.IsCorruption(),
                "case35 every interior byte offset splitting a WAL record is rejected");
        }

        std::string wrong_sequence;
        EncodeV2(&wrong_sequence, 2, lsm::ValueType::kValue, Key(0), Val(0));
        WriteBytes(wal_path, wrong_sequence);
        {
            lsm::WAL wal(wal_path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> records;
            const auto status = wal.Recover(0, &records,
                lsm::WalRecoveryMode::kTolerateCorruptedTail, nullptr, true,
                wrong_sequence.size(), 1);
            Check(status.IsCorruption(),
                "case35 CRC-valid record with mismatched durable sequence is rejected");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case36: WAL metadata callbacks run after segment/file durability and
    // before publication; a failed metadata commit becomes sticky fail-closed.
    // ------------------------------------------------------------------------
    void TestWalMetadataCallbacksAndStickyFailure() {
        const fs::path dir = Root() / "wal_metadata_callbacks";
        fs::remove_all(dir);
        fs::create_directories(dir);

        lsm::WAL::Tuning tuning;
        tuning.sync_interval_us = 10000;
        std::mutex callback_mu;
        std::condition_variable callback_cv;
        std::vector<std::pair<uint32_t, uint32_t>> published;
        std::vector<std::pair<uint32_t, uint64_t>> boundaries;
        bool publish_called = false;
        lsm::WAL::MetadataCallbacks callbacks;
        callbacks.publish_segments = [&](uint32_t first, uint32_t last) {
            std::lock_guard<std::mutex> lock(callback_mu);
            published.emplace_back(first, last);
            publish_called = true;
            callback_cv.notify_all();
            return lsm::Status::OK();
        };
        callbacks.durable_boundary = [&](uint32_t segment, uint64_t size, uint64_t) {
            std::lock_guard<std::mutex> lock(callback_mu);
            boundaries.emplace_back(segment, size);
            return lsm::Status::OK();
        };
        {
            lsm::WAL wal((dir / "WAL-901.log").generic_string(),
                false, 1, false, tuning, false, callbacks);
            Check(wal.OpenStatus().ok(), "case36 callback WAL opens");
            const lsm::Status tracked_reset = wal.RetireGeneration(nullptr, nullptr);
            Check(!tracked_reset.ok() &&
                tracked_reset.code() == lsm::Code::kInvalidArgument,
                "case36 MANIFEST-tracked WAL rejects non-transactional Reset");
            {
                std::unique_lock<std::mutex> lock(callback_mu);
                Check(callback_cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return publish_called; }),
                    "case36 segment publish callback is invoked by prebuild");
            }
            uint64_t sequence = 0;
            Check(wal.Append("callback-key", "callback-value",
                lsm::RecordType::kValue, &sequence, true).ok() && sequence == 1,
                "case36 explicit Sync waits for durable-boundary callback");
            Check(wal.StopAndSync().ok(),
                "case36 successful metadata callbacks permit clean StopAndSync");
            Check(lsm::FileSystem::Default()->FileExists(
                (dir / "WAL-901_1.log").generic_string()).ok(),
                "case36 MANIFEST-published prebuild segment survives WAL teardown");
            const auto published_snapshot = published;
            bool retained = !published_snapshot.empty();
            if (retained) {
                for (uint32_t segment = 1;
                    segment <= published_snapshot.front().second; ++segment) {
                    const fs::path prepared = dir /
                        ("WAL-901_" + std::to_string(segment) + ".log");
                    retained = retained && fs::exists(prepared);
                }
            }
            Check(retained,
                "case36 final Sync closes but retains every MANIFEST-published segment");
        }
        {
            std::lock_guard<std::mutex> lock(callback_mu);
            Check(!published.empty() && published.front().first == 1 &&
                published.front().second >= published.front().first,
                "case36 segment high-water callback covers a contiguous prepared range");
            Check(std::any_of(boundaries.begin(), boundaries.end(),
                [](const auto& item) { return item.first == 0 && item.second > 0; }),
                "case36 explicit Sync persists segment-zero durable boundary");
        }

        bool failed_publish_called = false;
        lsm::WAL::MetadataCallbacks failing;
        failing.publish_segments = [&](uint32_t, uint32_t) {
            std::lock_guard<std::mutex> lock(callback_mu);
            failed_publish_called = true;
            callback_cv.notify_all();
            return lsm::Status::IOError("injected MANIFEST publish failure");
        };
        {
            lsm::WAL wal((dir / "WAL-902.log").generic_string(),
                false, 1, false, tuning, false, failing);
            {
                std::unique_lock<std::mutex> lock(callback_mu);
                Check(callback_cv.wait_for(lock, std::chrono::seconds(5),
                    [&] { return failed_publish_called; }),
                    "case36 failing segment callback is reached");
            }
            const lsm::Status stopped = wal.StopAndSync();
            Check(!stopped.ok(),
                "case36 metadata callback failure remains sticky through StopAndSync");
            Check(!wal.Append("must-fail", "value", lsm::RecordType::kValue).ok(),
                "case36 WAL refuses writes after metadata callback failure");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case37: every WAL write/sync path must persist the actual final sequence
    // of the exact byte prefix being synced (not next_sequence-1).
    // ------------------------------------------------------------------------
    void TestWalDurableBoundaryTracksExactSequence() {
        struct Boundary {
            uint32_t segment;
            uint64_t size;
            uint64_t sequence;
        };
        const fs::path dir = Root() / "wal_durable_sequence";
        fs::remove_all(dir);
        fs::create_directories(dir);

        const auto run_explicit = [&](const std::string& name, bool cas, bool direct) {
            std::mutex mu;
            std::vector<Boundary> boundaries;
            lsm::WAL::MetadataCallbacks callbacks;
            callbacks.durable_boundary = [&](uint32_t segment, uint64_t size,
                uint64_t sequence) {
                std::lock_guard<std::mutex> lock(mu);
                boundaries.push_back({ segment, size, sequence });
                return lsm::Status::OK();
            };
            lsm::WAL::Tuning tuning;
            tuning.cas_leader = cas;
            tuning.direct_encode = direct;
            lsm::WAL wal((dir / (name + ".log")).generic_string(),
                false, 1, false, tuning, false, callbacks);
            Check(wal.OpenStatus().ok(), name + " WAL opens");

            uint64_t sequence = 0;
            Check(wal.Append("single", "value-1", lsm::RecordType::kValue,
                &sequence, true).ok() && sequence == 1,
                name + " single explicit Sync returns sequence one");

            std::vector<lsm::WriteBatch::Entry> entries(2);
            entries[0].key = "batch-a";
            entries[0].value = "value-2";
            entries[0].type = lsm::RecordType::kValue;
            entries[1].key = "batch-b";
            entries[1].value = "value-3";
            entries[1].type = lsm::RecordType::kValue;
            uint64_t first_sequence = 0;
            Check(wal.AppendBatch(entries, &first_sequence, true).ok() &&
                first_sequence == 2,
                name + " explicit AppendBatch reserves sequences two and three");
            Check(wal.StopAndSync().ok(), name + " StopAndSync succeeds");

            std::lock_guard<std::mutex> lock(mu);
            Check(boundaries.size() >= 2 &&
                boundaries[0].segment == 0 && boundaries[0].size > 0 &&
                boundaries[0].sequence == 1,
                name + " first durable boundary maps bytes to sequence one");
            Check(boundaries.size() >= 2 &&
                boundaries[1].segment == 0 &&
                boundaries[1].size > boundaries[0].size &&
                boundaries[1].sequence == 3,
                name + " batch durable boundary maps exact byte prefix to sequence three");
        };

        run_explicit("cv-buffered", false, false);
        run_explicit("cv-direct", false, true);
        run_explicit("cas-leader", true, false);

        const auto run_background = [&](const std::string& name, bool numbered) {
            std::mutex mu;
            std::condition_variable cv;
            std::vector<Boundary> boundaries;
            lsm::WAL::MetadataCallbacks callbacks;
            callbacks.publish_segments = [](uint32_t, uint32_t) {
                return lsm::Status::OK();
            };
            callbacks.durable_boundary = [&](uint32_t segment, uint64_t size,
                uint64_t sequence) {
                std::lock_guard<std::mutex> lock(mu);
                boundaries.push_back({ segment, size, sequence });
                cv.notify_all();
                return lsm::Status::OK();
            };
            lsm::WAL::Tuning tuning;
            tuning.sync_interval_us = 10000;
            const std::string path = numbered
                ? (dir / "WAL-944.log").generic_string()
                : (dir / "background-plain.log").generic_string();
            lsm::WAL wal(path, false, 1, false, tuning, false, callbacks);
            Check(wal.OpenStatus().ok(), name + " budget-mode WAL opens");
            Check(wal.Append("background", "value", lsm::RecordType::kValue).ok(),
                name + " asynchronous write is accepted");
            {
                std::unique_lock<std::mutex> lock(mu);
                Check(cv.wait_for(lock, std::chrono::seconds(5), [&] {
                    return std::any_of(boundaries.begin(), boundaries.end(),
                        [](const Boundary& boundary) { return boundary.sequence == 1; });
                }), name + " background Sync commits a durable boundary");
            }
            Check(wal.StopAndSync().ok(), name + " background worker stops cleanly");
            std::lock_guard<std::mutex> lock(mu);
            Check(std::any_of(boundaries.begin(), boundaries.end(),
                [](const Boundary& boundary) {
                    return boundary.segment == 0 && boundary.size > 0 &&
                        boundary.sequence == 1;
                }), name + " background boundary identifies the exact last record");
        };
        run_background("background-in-place", false);
        run_background("background-sealed", true);

        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case39: Transactional retirement drains and syncs the old tracked generation,
    // commits a new MANIFEST generation, returns a replacement WAL, and never
    // obsoletes/deletes the old generation prematurely.
    // ------------------------------------------------------------------------
    void TestTransactionalWalResetUsesManifestGenerationAnchor() {
        const auto run_case = [](const std::string& suffix, bool create_fails, bool cas_leader) {
            const fs::path dir = Root() / suffix;
            fs::remove_all(dir);
            fs::create_directories(dir);
            {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                suffix + " initialize MANIFEST");

            const auto callbacks_for = [&](uint64_t generation) {
                lsm::WAL::MetadataCallbacks callbacks;
                callbacks.generation = generation;
                callbacks.publish_segments = [&, generation](uint32_t first, uint32_t last) {
                    lsm::VersionEdit edit;
                    for (uint32_t segment = first; segment <= last; ++segment) {
                        edit.AddWalGeneration(
                            lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                            generation, segment);
                        if (segment == (std::numeric_limits<uint32_t>::max)()) break;
                    }
                    return versions.LogAndApply(&edit, {});
                };
                callbacks.durable_boundary = [&, generation](uint32_t segment,
                    uint64_t size, uint64_t sequence) {
                    lsm::VersionEdit edit;
                    edit.AddWalDurableBoundary(generation, segment, size, sequence);
                    return versions.LogAndApply(&edit, {});
                };
                return callbacks;
            };

            const auto create_generation = [&](uint64_t initial_sequence,
                std::unique_ptr<lsm::WAL>* out, uint64_t* generation,
                bool initial, bool use_cas_leader) -> lsm::Status {
                // 迁移注入点：case39 的 create_fails 建模为「创建新代际失败」。
                // 失败发生在任何文件/MANIFEST 变更之前，旧代际保持活跃且仍是唯一权威。
                if (!initial && create_fails)
                    return lsm::Status::IOError("injected generation creation failure");
                uint64_t number = 0;
                lsm::Status st = versions.NewFileNumber(&number);
                if (!st.ok()) return st;
                const std::string path =
                    (dir / ("WAL-" + std::to_string(number) + ".log")).generic_string();
                std::unique_ptr<lsm::WritableFile> file;
                st = lsm::FileSystem::Default()->NewWritableFile(path, &file);
                if (!st.ok()) return st;
                st = file->Sync();
                if (!st.ok()) return st;
                file.reset();
                st = lsm::FileSystem::Default()->SyncDir(dir.generic_string());
                if (!st.ok()) return st;

                lsm::VersionEdit edit;
                if (!versions.WalTrackingEnabled()) edit.EnableWalTracking(0);
                edit.AddWalGeneration(
                    lsm::VersionEdit::WalGenerationAction::kCreate, number, 0);
                if (initial) edit.SetLogNumber(number);
                st = versions.LogAndApply(&edit, {});
                if (!st.ok()) return st;

                lsm::WAL::Tuning tuning;
                tuning.cas_leader = use_cas_leader;
                auto created = std::make_unique<lsm::WAL>(path, false,
                    initial_sequence, false, tuning, false, callbacks_for(number));
                if (!created->OpenStatus().ok()) return created->OpenStatus();
                *generation = number;
                *out = std::move(created);
                return lsm::Status::OK();
            };

            std::unique_ptr<lsm::WAL> old_wal;
            uint64_t old_generation = 0;
            Check(create_generation(1, &old_wal, &old_generation, true, cas_leader).ok(),
                suffix + " create initial tracked generation");
            Check(old_wal && old_wal->Append("before-reset", "durable",
                lsm::RecordType::kValue, nullptr, true).ok(),
                suffix + " append old-generation data");

            std::vector<uint64_t> old_sequences;
            std::mutex old_sequences_mu;
            std::atomic<int> writers_ready{ 0 };
            std::atomic<int> first_writes_done{ 0 };
            std::atomic<bool> release_writers{ false };
            std::vector<std::thread> writers;
            if (!create_fails) {
                constexpr int kWriterCount = 6;
                constexpr int kWritesPerWriter = 64;
                writers.reserve(kWriterCount);
                for (int writer = 0; writer < kWriterCount; ++writer) {
                    writers.emplace_back([&, writer] {
                        const std::string value(4096, static_cast<char>('a' + writer));
                        writers_ready.fetch_add(1, std::memory_order_release);
                        while (!release_writers.load(std::memory_order_acquire))
                            std::this_thread::yield();
                        for (int i = 0; i < kWritesPerWriter; ++i) {
                            uint64_t sequence = 0;
                            const auto status = old_wal->Append(
                                "reset-race-" + std::to_string(writer) + "-" +
                                    std::to_string(i),
                                value, lsm::RecordType::kValue, &sequence, false);
                            if (!status.ok()) break;
                            {
                                std::lock_guard<std::mutex> lock(old_sequences_mu);
                                old_sequences.push_back(sequence);
                            }
                            if (i == 0)
                                first_writes_done.fetch_add(1, std::memory_order_release);
                        }
                    });
                }
                const auto writers_deadline = std::chrono::steady_clock::now() +
                    std::chrono::seconds(10);
                while (writers_ready.load(std::memory_order_acquire) != kWriterCount &&
                    std::chrono::steady_clock::now() < writers_deadline)
                    std::this_thread::yield();
                Check(writers_ready.load(std::memory_order_acquire) == kWriterCount,
                    suffix + " all concurrent writers reach the start barrier");
                release_writers.store(true, std::memory_order_release);
                while (first_writes_done.load(std::memory_order_acquire) != kWriterCount &&
                    std::chrono::steady_clock::now() < writers_deadline)
                    std::this_thread::yield();
                Check(first_writes_done.load(std::memory_order_acquire) == kWriterCount,
                    suffix + " every concurrent writer commits its first old-generation record");
            }

            std::unique_ptr<lsm::WAL> replacement;
            uint64_t new_generation = 0;
            uint64_t retired_generation = 0;
            if (create_fails) {
                // 新语义：新代际创建发生在 RetireGeneration 之前；创建失败时旧 WAL
                // 尚未退役，保持活跃、可继续写，MANIFEST 中仍只有旧代际这一权威代际。
                const lsm::Status create_status = create_generation(
                    1, &replacement, &new_generation, false, cas_leader);
                Check(!create_status.ok() && !replacement && new_generation == 0,
                    suffix + " failed new-generation creation publishes no replacement");
                Check(old_wal->Append("after-failed-create", "still-writable",
                    lsm::RecordType::kValue).ok(),
                    suffix + " old WAL stays active after new-generation creation failure");
                const auto states = versions.WalGenerations();
                Check(states.size() == 1 && !states.at(old_generation).obsolete,
                    suffix + " old generation remains the sole authoritative generation");
            } else {
                // 新语义：先用陈旧序号预建新代际，join 写者即排空，再据旧序号对齐
                // 起始序号，最后退役旧代际（RetireGeneration 内部仍会关闸/排空/最终同步）。
                const lsm::Status create_status = create_generation(
                    1, &replacement, &new_generation, false, cas_leader);
                Check(create_status.ok() && replacement && new_generation != 0,
                    suffix + " pre-created replacement generation is open and tracked");
                for (auto& writer : writers) writer.join();
                uint64_t final_sequence = 1;
                {
                    std::lock_guard<std::mutex> lock(old_sequences_mu);
                    for (const auto sequence : old_sequences)
                        final_sequence = (std::max)(final_sequence, sequence);
                }
                replacement->SetNextSequence(final_sequence + 1);
                const lsm::Status reset = old_wal->RetireGeneration(
                    &replacement, &retired_generation);
                Check(reset.ok() && replacement &&
                    retired_generation == old_generation,
                    suffix + " RetireGeneration returns a new generation and retired identity");
                if (reset.ok() && replacement) {
                const auto states = versions.WalGenerations();
                Check(states.size() == 2 &&
                    !states.at(old_generation).obsolete &&
                    !states.at(new_generation).obsolete,
                    suffix + " retirement retains both generations without early obsolete");
                Check(fs::exists(dir / ("WAL-" + std::to_string(old_generation) + ".log")),
                    suffix + " retirement does not delete the old WAL file");
                Check(!old_wal->Append("stale-writer", "must-fail",
                    lsm::RecordType::kValue).ok(),
                    suffix + " stopped old WAL rejects writes after retirement");
                uint64_t max_old_sequence = 1;
                {
                    std::lock_guard<std::mutex> lock(old_sequences_mu);
                    for (const auto sequence : old_sequences)
                        max_old_sequence = (std::max)(max_old_sequence, sequence);
                    std::sort(old_sequences.begin(), old_sequences.end());
                    Check(std::adjacent_find(old_sequences.begin(), old_sequences.end()) ==
                        old_sequences.end(),
                        suffix + " concurrent old-generation writers receive unique sequences");
                }
                uint64_t sequence = 0;
                Check(replacement->Append("after-reset", "new-generation",
                    lsm::RecordType::kValue, &sequence, true).ok() &&
                    sequence == max_old_sequence + 1,
                    suffix + " replacement continues after every admitted old-generation sequence");
                Check(replacement->StopAndSync().ok(),
                    suffix + " replacement StopAndSync succeeds");
                old_wal.reset();
                replacement.reset();

                const auto durable_states = versions.WalGenerations();
                for (const auto generation : { old_generation, new_generation }) {
                    const auto& state = durable_states.at(generation);
                    const auto boundary = state.durable_segments.find(0);
                    Check(boundary != state.durable_segments.end() &&
                        boundary->second.has_durable_boundary,
                        suffix + " both generations have durable sequence metadata");
                    if (boundary == state.durable_segments.end()) continue;
                    const std::string path =
                        (dir / ("WAL-" + std::to_string(generation) + ".log")).generic_string();
                    lsm::WAL reader(path, false, 1, false, lsm::WAL::Tuning{}, true);
                    std::vector<lsm::WAL::Record> records;
                    const auto recovered = reader.Recover(0, &records,
                        lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                        boundary->second.durable_size, boundary->second.last_sequence);
                    const size_t expected_records = generation == old_generation
                        ? old_sequences.size() + 1 : 1;
                    Check(recovered.ok() && records.size() == expected_records,
                        suffix + " each generation independently recovers every acknowledged record");
                }

                lsm::VersionEdit obsolete;
                obsolete.SetLogNumber(new_generation);
                obsolete.AddWalGeneration(
                    lsm::VersionEdit::WalGenerationAction::kObsolete,
                    old_generation, 0);
                Check(versions.LogAndApply(&obsolete, {}).ok(),
                    suffix + " old generation becomes obsolete only after replay-floor advance");
                }
            }
            old_wal.reset();
            replacement.reset();
            }
            fs::remove_all(dir);
        };
        run_case("transactional_wal_reset_legacy_concurrent", false, false);
        run_case("transactional_wal_reset_cas_concurrent", false, true);
        run_case("transactional_wal_reset_create_failure", true, false);
    }

    // ------------------------------------------------------------------------
    // case40: Transactional retirement fails (without adopting the pre-created
    // replacement) when the old generation's final Sync fails; the old file
    // remains authoritative.
    // ------------------------------------------------------------------------
    void TestTransactionalWalResetStopsOnOldFinalSyncFailure() {
        const fs::path dir = Root() / "transactional_wal_reset_old_sync_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        {
        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride fs_override(&injected);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
        Check(versions.Recover().ok(), "case40 initialize MANIFEST");

        uint64_t generation = 0;
        Check(versions.NewFileNumber(&generation).ok(),
            "case40 reserve old WAL generation number");
        const std::string path =
            (dir / ("WAL-" + std::to_string(generation) + ".log")).generic_string();
        std::unique_ptr<lsm::WritableFile> file;
        Check(lsm::FileSystem::Default()->NewWritableFile(path, &file).ok(),
            "case40 create old segment zero");
        Check(file && file->Sync().ok(), "case40 sync old segment zero");
        file.reset();
        Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
            "case40 sync old generation directory entry");

        lsm::VersionEdit create;
        create.EnableWalTracking(0);
        create.SetLogNumber(generation);
        create.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kCreate, generation, 0);
        Check(versions.LogAndApply(&create, {}).ok(),
            "case40 commit old generation to MANIFEST");

        lsm::WAL::MetadataCallbacks callbacks;
        callbacks.generation = generation;
        callbacks.publish_segments = [](uint32_t, uint32_t) {
            return lsm::Status::OK();
        };
        callbacks.durable_boundary = [&](uint32_t segment, uint64_t size,
            uint64_t sequence) {
            lsm::VersionEdit edit;
            edit.AddWalDurableBoundary(generation, segment, size, sequence);
            return versions.LogAndApply(&edit, {});
        };
        lsm::WAL old_wal(path, true, 1, false, lsm::WAL::Tuning{}, false, callbacks);
        Check(old_wal.OpenStatus().ok(), "case40 open old tracked WAL");
        Check(old_wal.Append("confirmed-before-reset", "value",
            lsm::RecordType::kValue, nullptr, true).ok(),
            "case40 acknowledge data before injected final Sync failure");

        // 新语义：先成功创建 replacement（提交 kCreate），再让 RetireGeneration 在
        // 内部 StopAndSync 失败；旧 WAL fail-closed，replacement 未被采用（调用方 reset）。
        uint64_t new_generation = 0;
        Check(versions.NewFileNumber(&new_generation).ok() &&
            new_generation > generation,
            "case40 reserve replacement generation number");
        const std::string new_path =
            (dir / ("WAL-" + std::to_string(new_generation) + ".log")).generic_string();
        std::unique_ptr<lsm::WritableFile> new_file;
        Check(lsm::FileSystem::Default()->NewWritableFile(new_path, &new_file).ok(),
            "case40 create replacement segment zero");
        Check(new_file && new_file->Sync().ok(), "case40 sync replacement segment zero");
        new_file.reset();
        Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
            "case40 sync replacement directory entry");

        lsm::VersionEdit create_new;
        create_new.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kCreate, new_generation, 0);
        Check(versions.LogAndApply(&create_new, {}).ok(),
            "case40 commit replacement generation to MANIFEST");

        lsm::WAL::MetadataCallbacks next_callbacks;
        next_callbacks.generation = new_generation;
        next_callbacks.publish_segments = [](uint32_t, uint32_t) {
            return lsm::Status::OK();
        };
        next_callbacks.durable_boundary = [&](uint32_t segment, uint64_t size,
            uint64_t sequence) {
            lsm::VersionEdit edit;
            edit.AddWalDurableBoundary(new_generation, segment, size, sequence);
            return versions.LogAndApply(&edit, {});
        };
        auto replacement = std::make_unique<lsm::WAL>(new_path, true, 2,
            false, lsm::WAL::Tuning{}, false, next_callbacks);
        Check(replacement->OpenStatus().ok(),
            "case40 replacement generation opens");

        plan->Arm(test::FaultPoint::kSync, path, test::FaultAction::kError);
        uint64_t retired_generation = 0;
        const lsm::Status reset = old_wal.RetireGeneration(
            &replacement, &retired_generation);
        Check(!reset.ok() && replacement && retired_generation == 0,
            "case40 old final Sync failure fails retirement without adopting replacement");
        Check(!plan->IsArmed(),
            "case40 old WAL Sync fault was consumed by retirement finalization");
        Check(lsm::FileSystem::Default()->FileExists(path).ok(),
            "case40 old WAL file is preserved after final Sync failure");
        Check(!old_wal.Append("after-failed-reset", "must-fail",
            lsm::RecordType::kValue).ok(),
            "case40 old WAL is fail-closed after final Sync failure");
        const auto states = versions.WalGenerations();
        Check(states.size() == 2 && !states.at(generation).obsolete &&
            !states.at(new_generation).obsolete &&
            versions.LogNumber() == generation,
            "case40 MANIFEST still identifies the old generation as authoritative");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case41: Transactional retirement must also work when the old generation's
    // active WAL file is a numbered segment rather than the base segment zero.
    // ------------------------------------------------------------------------
    void TestTransactionalWalResetFromNonzeroSegment() {
        const fs::path dir = Root() / "transactional_wal_reset_nonzero_segment";
        fs::remove_all(dir);
        fs::create_directories(dir);
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(), "case41 initialize MANIFEST");

            uint64_t old_generation = 0;
            Check(versions.NewFileNumber(&old_generation).ok(),
                "case41 reserve old generation");
            const auto create_empty_file = [&](const std::string& path) {
                std::unique_ptr<lsm::WritableFile> file;
                const auto st = lsm::FileSystem::Default()->NewWritableFile(path, &file);
                if (!st.ok()) return st;
                const auto sync = file->Sync();
                if (!sync.ok()) return sync;
                file.reset();
                return lsm::Status::OK();
            };
            const std::string old_base =
                (dir / ("WAL-" + std::to_string(old_generation) + ".log")).generic_string();
            const std::string old_segment =
                (dir / ("WAL-" + std::to_string(old_generation) + "_1.log")).generic_string();
            Check(create_empty_file(old_base).ok() &&
                create_empty_file(old_segment).ok(),
                "case41 create base and active segment files");
            Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
                "case41 sync old generation directory");

            lsm::VersionEdit create_old;
            create_old.EnableWalTracking(0);
            create_old.SetLogNumber(old_generation);
            create_old.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, old_generation, 0);
            create_old.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kPublishSegment, old_generation, 1);
            Check(versions.LogAndApply(&create_old, {}).ok(),
                "case41 MANIFEST publishes segment one");

            const auto callbacks_for = [&](uint64_t generation) {
                lsm::WAL::MetadataCallbacks callbacks;
                callbacks.generation = generation;
                callbacks.publish_segments = [](uint32_t, uint32_t) {
                    return lsm::Status::OK();
                };
                callbacks.durable_boundary = [&, generation](uint32_t segment,
                    uint64_t size, uint64_t sequence) {
                    lsm::VersionEdit edit;
                    edit.AddWalDurableBoundary(generation, segment, size, sequence);
                    return versions.LogAndApply(&edit, {});
                };
                return callbacks;
            };

            auto old_wal = std::make_unique<lsm::WAL>(old_segment, true, 1,
                false, lsm::WAL::Tuning{}, false, callbacks_for(old_generation));
            Check(old_wal->OpenStatus().ok() && old_wal->Generation() == old_generation,
                "case41 open active segment one with matching generation identity");
            Check(old_wal->Append("old-segment-key", "old-segment-value",
                lsm::RecordType::kValue, nullptr, true).ok(),
                "case41 persist record in active segment one");

            std::unique_ptr<lsm::WAL> replacement;
            uint64_t new_generation = 0;
            uint64_t retired_generation = 0;
            const auto create_generation = [&](uint64_t initial_sequence,
                std::unique_ptr<lsm::WAL>* out, uint64_t* generation) {
                uint64_t number = 0;
                auto st = versions.NewFileNumber(&number);
                if (!st.ok()) return st;
                const std::string path =
                    (dir / ("WAL-" + std::to_string(number) + ".log")).generic_string();
                st = create_empty_file(path);
                if (!st.ok()) return st;
                st = lsm::FileSystem::Default()->SyncDir(dir.generic_string());
                if (!st.ok()) return st;
                lsm::VersionEdit create;
                create.AddWalGeneration(
                    lsm::VersionEdit::WalGenerationAction::kCreate, number, 0);
                st = versions.LogAndApply(&create, {});
                if (!st.ok()) return st;
                auto next = std::make_unique<lsm::WAL>(path, true,
                    initial_sequence, false, lsm::WAL::Tuning{}, false,
                    callbacks_for(number));
                if (!next->OpenStatus().ok()) return next->OpenStatus();
                *generation = number;
                *out = std::move(next);
                return lsm::Status::OK();
            };
            // 顺序写场景：旧代际只有 seq=1 一条记录，下一序号确定是 2。
            const lsm::Status create_status = create_generation(
                2, &replacement, &new_generation);
            Check(create_status.ok() && replacement && new_generation > old_generation,
                "case41 pre-created replacement generation is open and tracked");
            const lsm::Status reset = old_wal->RetireGeneration(
                &replacement, &retired_generation);
            Check(reset.ok() && replacement &&
                retired_generation == old_generation,
                "case41 RetireGeneration accepts a tracked nonzero active segment");
            if (reset.ok() && replacement) {
                Check(new_generation > old_generation,
                    "case41 replacement generation is newer than old generation");
                const auto states = versions.WalGenerations();
                const auto old_state = states.find(old_generation);
                bool has_old_boundary = false;
                uint64_t old_durable_size = 0;
                uint64_t old_last_sequence = 0;
                if (old_state != states.end()) {
                    const auto segment_state = old_state->second.durable_segments.find(1);
                    if (segment_state != old_state->second.durable_segments.end() &&
                        segment_state->second.has_durable_boundary) {
                        has_old_boundary = segment_state->second.last_sequence == 1;
                        old_durable_size = segment_state->second.durable_size;
                        old_last_sequence = segment_state->second.last_sequence;
                    }
                }
                Check(has_old_boundary,
                    "case41 final Sync records the old active segment boundary");
                Check(fs::exists(old_base) && fs::exists(old_segment),
                    "case41 retirement preserves both old generation files");
                Check(!old_wal->Append("stale", "must-fail",
                    lsm::RecordType::kValue).ok(),
                    "case41 old segment WAL is stopped after retirement");
                uint64_t sequence = 0;
                Check(replacement->Append("new-generation-key", "new-generation-value",
                    lsm::RecordType::kValue, &sequence, true).ok() && sequence == 2,
                    "case41 new generation continues global sequence");
                Check(replacement->StopAndSync().ok(),
                    "case41 replacement final Sync succeeds");
                const auto after_new_sync = versions.WalGenerations();
                const auto new_state = after_new_sync.find(new_generation);
                bool new_boundary_ok = false;
                if (new_state != after_new_sync.end()) {
                    const auto new_boundary = new_state->second.durable_segments.find(0);
                    new_boundary_ok = new_boundary != new_state->second.durable_segments.end() &&
                        new_boundary->second.has_durable_boundary &&
                        new_boundary->second.last_sequence == 2;
                }
                Check(new_boundary_ok,
                    "case41 replacement durable boundary records sequence two");
                old_wal.reset();
                replacement.reset();

                if (has_old_boundary) {
                    lsm::WAL reader(old_segment, false, 1,
                        false, lsm::WAL::Tuning{}, true);
                    std::vector<lsm::WAL::Record> records;
                    const auto recovered = reader.Recover(0, &records,
                        lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                        old_durable_size, old_last_sequence);
                    Check(recovered.ok() && records.size() == 1 &&
                        records[0].key == "old-segment-key",
                        "case41 old nonzero segment remains independently recoverable");
                }

                lsm::VersionEdit obsolete;
                obsolete.SetLogNumber(new_generation);
                obsolete.AddWalGeneration(
                    lsm::VersionEdit::WalGenerationAction::kObsolete,
                    old_generation, 0);
                Check(versions.LogAndApply(&obsolete, {}).ok(),
                    "case41 obsolete old generation only after replay-floor advance");
            }
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case42: MANIFEST kCreate Append/Sync uncertain outcomes preserve old and new files.
    // A failed new-generation creation (uncertain kCreate) leaves the old generation
    // active, and reopen trusts MANIFEST to resolve the outcome.
    // ------------------------------------------------------------------------
    void TestTransactionalWalResetManifestCreateUncertain() {
        const auto run_case = [](const std::string& suffix,
            test::FaultPoint fault_point, test::FaultAction action) {
        const fs::path dir = Root() / suffix;
        fs::remove_all(dir);
        fs::create_directories(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride override_fs(&injected);

        uint64_t old_generation = 0;
        uint64_t new_generation = 0;
        std::string old_path;
        std::string new_path;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(), "case42 initialize MANIFEST");
            Check(versions.NewFileNumber(&old_generation).ok(),
                "case42 reserve old generation");

            old_path = (dir / ("WAL-" + std::to_string(old_generation) + ".log")).generic_string();
            std::unique_ptr<lsm::WritableFile> old_file;
            Check(lsm::FileSystem::Default()->NewWritableFile(old_path, &old_file).ok(),
                "case42 create old segment zero");
            Check(old_file && old_file->Sync().ok(), "case42 sync old segment zero");
            old_file.reset();
            Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
                "case42 sync old segment directory");

            lsm::VersionEdit create_old;
            create_old.EnableWalTracking(0);
            create_old.SetLogNumber(old_generation);
            create_old.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, old_generation, 0);
            Check(versions.LogAndApply(&create_old, {}).ok(),
                "case42 commit old generation");

            lsm::WAL::MetadataCallbacks callbacks;
            callbacks.generation = old_generation;
            callbacks.publish_segments = [](uint32_t, uint32_t) {
                return lsm::Status::OK();
            };
            callbacks.durable_boundary = [&](uint32_t segment, uint64_t size,
                uint64_t sequence) {
                lsm::VersionEdit edit;
                edit.AddWalDurableBoundary(old_generation, segment, size, sequence);
                return versions.LogAndApply(&edit, {});
            };
            lsm::WAL old_wal(old_path, true, 1, false,
                lsm::WAL::Tuning{}, false, callbacks);
            Check(old_wal.OpenStatus().ok(), "case42 open old WAL");
            Check(old_wal.Append("confirmed-before-uncertain-create", "value",
                lsm::RecordType::kValue, nullptr, true).ok(),
                "case42 persist acknowledged old-generation data");

            const auto create_generation = [&](uint64_t initial_sequence,
                std::unique_ptr<lsm::WAL>* out, uint64_t* generation) {
                auto st = versions.NewFileNumber(&new_generation);
                if (!st.ok()) return st;
                new_path = (dir / ("WAL-" + std::to_string(new_generation) + ".log")).generic_string();
                std::unique_ptr<lsm::WritableFile> file;
                st = lsm::FileSystem::Default()->NewWritableFile(new_path, &file);
                if (!st.ok()) return st;
                st = file->Sync();
                if (!st.ok()) return st;
                file.reset();
                st = lsm::FileSystem::Default()->SyncDir(dir.generic_string());
                if (!st.ok()) return st;

                // New WAL file and directory entry are durable. Inject an uncertain
                // MANIFEST Append-after-write or Sync failure at the kCreate boundary.
                plan->Arm(fault_point, "MANIFEST-", action);
                lsm::VersionEdit create_new;
                create_new.AddWalGeneration(
                    lsm::VersionEdit::WalGenerationAction::kCreate, new_generation, 0);
                st = versions.LogAndApply(&create_new, {});
                if (!st.ok()) return st;

                lsm::WAL::MetadataCallbacks next_callbacks;
                next_callbacks.generation = new_generation;
                next_callbacks.publish_segments = [](uint32_t, uint32_t) {
                    return lsm::Status::OK();
                };
                next_callbacks.durable_boundary = [&](uint32_t segment, uint64_t size,
                    uint64_t sequence) {
                    lsm::VersionEdit edit;
                    edit.AddWalDurableBoundary(new_generation, segment, size, sequence);
                    return versions.LogAndApply(&edit, {});
                };
                auto next = std::make_unique<lsm::WAL>(new_path, true,
                    initial_sequence, false, lsm::WAL::Tuning{}, false,
                    next_callbacks);
                if (!next->OpenStatus().ok()) return next->OpenStatus();
                *generation = new_generation;
                *out = std::move(next);
                return lsm::Status::OK();
            };

            // 语义差异：旧流程 Reset 会把旧 WAL fail-closed；新流程在创建新代际
            // （kCreate 不确定失败）之后、退役之前就返回，旧 WAL 从未被 RetireGeneration
            // 退役。但不确定的 kCreate 已把 MANIFEST 置为「不确定提交态」，后续任何
            // durable-boundary 提交都会失败，故此处不再尝试写旧 WAL（避免污染其文件）。
            std::unique_ptr<lsm::WAL> replacement;
            const lsm::Status create_status = create_generation(
                2, &replacement, &new_generation);
            Check(!create_status.ok() && !replacement,
                "case42 uncertain MANIFEST kCreate Append/Sync fails new-generation creation");
            Check(!plan->IsArmed(), "case42 MANIFEST Append/Sync fault was consumed");
        }

        Check(!old_path.empty() && fs::exists(old_path),
            "case42 old WAL file remains after uncertain MANIFEST commit");
        Check(!new_path.empty() && fs::exists(new_path),
            "case42 new segment file remains after uncertain MANIFEST commit");
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
            Check(reopened.Recover().ok(),
                "case42 reopen resolves uncertain kCreate from MANIFEST bytes");
            const auto generations = reopened.WalGenerations();
            const auto old_state = generations.find(old_generation);
            Check(old_state != generations.end() && !old_state->second.obsolete,
                "case42 old generation remains replayable after reopen");
            const auto new_state = generations.find(new_generation);
            if (new_state != generations.end()) {
                Check(!new_state->second.obsolete && fs::exists(new_path),
                    "case42 if kCreate survived, its already-durable new file exists");
            }
            if (old_state != generations.end()) {
                const auto boundary = old_state->second.durable_segments.find(0);
                Check(boundary != old_state->second.durable_segments.end() &&
                    boundary->second.has_durable_boundary,
                    "case42 old acknowledged data retains its durable boundary");
                if (boundary != old_state->second.durable_segments.end()) {
                    lsm::WAL reader(old_path, false, 1,
                        false, lsm::WAL::Tuning{}, true);
                    std::vector<lsm::WAL::Record> records;
                    const auto recovered = reader.Recover(0, &records,
                        lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                        boundary->second.durable_size, boundary->second.last_sequence);
                    Check(recovered.ok() && records.size() == 1 &&
                        records[0].key == "confirmed-before-uncertain-create",
                        "case42 acknowledged old-generation data remains recoverable");
                }
            }
        }
        fs::remove_all(dir);
        };
        run_case("transactional_wal_reset_manifest_sync_uncertain",
            test::FaultPoint::kSync, test::FaultAction::kError);
        run_case("transactional_wal_reset_manifest_append_uncertain",
            test::FaultPoint::kAppend, test::FaultAction::kThrowExceptionAfter);
    }

    // ------------------------------------------------------------------------
    // case43: New-generation creation failures before and after MANIFEST kCreate.
    // Directory Sync failure leaves an orphan only; WAL handle-open failure
    // after kCreate leaves the new generation authoritative and its file intact.
    // ------------------------------------------------------------------------
    void TestTransactionalWalResetFactoryPreparationFailures() {
        const auto run_case = [](const std::string& suffix, bool fail_open_after_create) {
            const fs::path dir = Root() / suffix;
            fs::remove_all(dir);
            fs::create_directories(dir);
            auto plan = std::make_shared<test::FaultPlan>();
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);

            uint64_t old_generation = 0;
            uint64_t new_generation = 0;
            std::string old_path;
            std::string new_path;
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
                Check(versions.Recover().ok(), suffix + " initialize MANIFEST");
                Check(versions.NewFileNumber(&old_generation).ok(),
                    suffix + " reserve old generation");
                old_path = (dir / ("WAL-" + std::to_string(old_generation) + ".log")).generic_string();
                std::unique_ptr<lsm::WritableFile> old_file;
                Check(lsm::FileSystem::Default()->NewWritableFile(old_path, &old_file).ok(),
                    suffix + " create old segment zero");
                Check(old_file && old_file->Sync().ok(), suffix + " sync old segment zero");
                old_file.reset();
                Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
                    suffix + " sync old directory entry");

                lsm::VersionEdit create_old;
                create_old.EnableWalTracking(0);
                create_old.SetLogNumber(old_generation);
                create_old.AddWalGeneration(
                    lsm::VersionEdit::WalGenerationAction::kCreate, old_generation, 0);
                Check(versions.LogAndApply(&create_old, {}).ok(),
                    suffix + " commit old generation");

                lsm::WAL::MetadataCallbacks callbacks;
                callbacks.generation = old_generation;
                callbacks.publish_segments = [](uint32_t, uint32_t) {
                    return lsm::Status::OK();
                };
                callbacks.durable_boundary = [&](uint32_t segment, uint64_t size,
                    uint64_t sequence) {
                    lsm::VersionEdit edit;
                    edit.AddWalDurableBoundary(old_generation, segment, size, sequence);
                    return versions.LogAndApply(&edit, {});
                };
                lsm::WAL old_wal(old_path, true, 1, false,
                    lsm::WAL::Tuning{}, false, callbacks);
                Check(old_wal.OpenStatus().ok(), suffix + " open old WAL");
                Check(old_wal.Append("old-confirmed", "value",
                    lsm::RecordType::kValue, nullptr, true).ok(),
                    suffix + " persist old acknowledged data");

                const auto create_generation = [&](uint64_t initial_sequence,
                    std::unique_ptr<lsm::WAL>* out, uint64_t* generation) {
                    auto st = versions.NewFileNumber(&new_generation);
                    if (!st.ok()) return st;
                    new_path = (dir / ("WAL-" + std::to_string(new_generation) + ".log")).generic_string();
                    std::unique_ptr<lsm::WritableFile> file;
                    st = lsm::FileSystem::Default()->NewWritableFile(new_path, &file);
                    if (!st.ok()) return st;
                    st = file->Sync();
                    if (!st.ok()) return st;
                    file.reset();

                    if (!fail_open_after_create) {
                        plan->Arm(test::FaultPoint::kSyncDir, dir.generic_string(),
                            test::FaultAction::kError);
                        return lsm::FileSystem::Default()->SyncDir(dir.generic_string());
                    }

                    st = lsm::FileSystem::Default()->SyncDir(dir.generic_string());
                    if (!st.ok()) return st;
                    lsm::VersionEdit create_new;
                    create_new.AddWalGeneration(
                        lsm::VersionEdit::WalGenerationAction::kCreate, new_generation, 0);
                    st = versions.LogAndApply(&create_new, {});
                    if (!st.ok()) return st;

                    plan->Arm(test::FaultPoint::kNewAppendableFile, new_path,
                        test::FaultAction::kError);
                    lsm::WAL::MetadataCallbacks next_callbacks;
                    next_callbacks.generation = new_generation;
                    next_callbacks.publish_segments = [](uint32_t, uint32_t) {
                        return lsm::Status::OK();
                    };
                    next_callbacks.durable_boundary = [&](uint32_t segment,
                        uint64_t size, uint64_t sequence) {
                        lsm::VersionEdit edit;
                        edit.AddWalDurableBoundary(new_generation, segment, size, sequence);
                        return versions.LogAndApply(&edit, {});
                    };
                    auto next = std::make_unique<lsm::WAL>(new_path, true,
                        initial_sequence, false, lsm::WAL::Tuning{}, false,
                        next_callbacks);
                    *generation = new_generation;
                    if (!next->OpenStatus().ok()) return next->OpenStatus();
                    *out = std::move(next);
                    return lsm::Status::OK();
                };

                // 新语义：新代际创建（目录同步 / kCreate 后 WAL 打开）失败时，
                // 旧 WAL 尚未退役，保持活跃、可继续写。
                std::unique_ptr<lsm::WAL> replacement;
                const lsm::Status create_status = create_generation(
                    2, &replacement, &new_generation);
                Check(!create_status.ok() && !replacement,
                    suffix + " new-generation preparation failure is surfaced to the caller");
                Check(!plan->IsArmed(), suffix + " injected creation failure was consumed");
                Check(old_wal.Append("after-failed-create", "still-writable",
                    lsm::RecordType::kValue).ok(),
                    suffix + " old WAL stays active after new-generation preparation failure");
            }

            Check(fs::exists(old_path), suffix + " old WAL file is preserved");
            Check(fs::exists(new_path), suffix + " precreated new WAL file is preserved");
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
                Check(reopened.Recover().ok(), suffix + " reopen MANIFEST");
                const auto generations = reopened.WalGenerations();
                const auto old_state = generations.find(old_generation);
                Check(old_state != generations.end() && !old_state->second.obsolete,
                    suffix + " old generation remains replayable");
                const auto new_state = generations.find(new_generation);
                if (fail_open_after_create) {
                    Check(new_state != generations.end() && !new_state->second.obsolete,
                        suffix + " committed kCreate remains authoritative after WAL open failure");
                } else {
                    Check(new_state == generations.end(),
                        suffix + " directory Sync failure cannot publish kCreate");
                }
                if (old_state != generations.end()) {
                    const auto boundary = old_state->second.durable_segments.find(0);
                    Check(boundary != old_state->second.durable_segments.end() &&
                        boundary->second.has_durable_boundary,
                        suffix + " old acknowledged data retains durable metadata");
                    if (boundary != old_state->second.durable_segments.end()) {
                        lsm::WAL reader(old_path, false, 1,
                            false, lsm::WAL::Tuning{}, true);
                        std::vector<lsm::WAL::Record> records;
                        const auto recovered = reader.Recover(0, &records,
                            lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                            boundary->second.durable_size, boundary->second.last_sequence);
                        Check(recovered.ok() && records.size() == 2 &&
                            records[0].key == "old-confirmed" &&
                            records[1].key == "after-failed-create",
                            suffix + " old generation stays writable and recoverable after creation failure");
                    }
                }
            }
            fs::remove_all(dir);
        };
        run_case("transactional_wal_reset_directory_sync_failure", false);
        run_case("transactional_wal_reset_new_wal_open_failure", true);
    }

    // ------------------------------------------------------------------------
    // case44: RetireGeneration rejects a pre-created replacement with a mismatched
    // generation identity or a sequence base overlapping the drained WAL.
    // ------------------------------------------------------------------------
    void TestTransactionalWalResetRejectsMismatchedReplacement() {
        const auto run_case = [](const std::string& suffix,
            bool wrong_generation, bool wrong_sequence) {
            const fs::path dir = Root() / suffix;
            fs::remove_all(dir);
            fs::create_directories(dir);
            uint64_t old_generation = 0;
            uint64_t new_generation = 0;
            std::string old_path;
            std::string new_path;
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
                Check(versions.Recover().ok(), suffix + " initialize MANIFEST");
                Check(versions.NewFileNumber(&old_generation).ok(),
                    suffix + " reserve old generation");
                old_path = (dir / ("WAL-" + std::to_string(old_generation) + ".log")).generic_string();
                std::unique_ptr<lsm::WritableFile> old_file;
                Check(lsm::FileSystem::Default()->NewWritableFile(old_path, &old_file).ok(),
                    suffix + " create old segment zero");
                Check(old_file && old_file->Sync().ok(), suffix + " sync old segment zero");
                old_file.reset();
                Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
                    suffix + " sync old directory");

                lsm::VersionEdit create_old;
                create_old.EnableWalTracking(0);
                create_old.SetLogNumber(old_generation);
                create_old.AddWalGeneration(
                    lsm::VersionEdit::WalGenerationAction::kCreate, old_generation, 0);
                Check(versions.LogAndApply(&create_old, {}).ok(),
                    suffix + " commit old generation");

                lsm::WAL::MetadataCallbacks old_callbacks;
                old_callbacks.generation = old_generation;
                old_callbacks.publish_segments = [](uint32_t, uint32_t) {
                    return lsm::Status::OK();
                };
                old_callbacks.durable_boundary = [&](uint32_t segment, uint64_t size,
                    uint64_t sequence) {
                    lsm::VersionEdit edit;
                    edit.AddWalDurableBoundary(old_generation, segment, size, sequence);
                    return versions.LogAndApply(&edit, {});
                };
                lsm::WAL old_wal(old_path, true, 1, false,
                    lsm::WAL::Tuning{}, false, old_callbacks);
                Check(old_wal.OpenStatus().ok(), suffix + " open old WAL");
                Check(old_wal.Append("old-confirmed", "value",
                    lsm::RecordType::kValue, nullptr, true).ok(),
                    suffix + " persist old acknowledged data");

                const auto create_generation = [&](uint64_t initial_sequence,
                    std::unique_ptr<lsm::WAL>* out, uint64_t* generation) {
                    auto st = versions.NewFileNumber(&new_generation);
                    if (!st.ok()) return st;
                    new_path = (dir / ("WAL-" + std::to_string(new_generation) + ".log")).generic_string();
                    std::unique_ptr<lsm::WritableFile> file;
                    st = lsm::FileSystem::Default()->NewWritableFile(new_path, &file);
                    if (!st.ok()) return st;
                    st = file->Sync();
                    if (!st.ok()) return st;
                    file.reset();
                    st = lsm::FileSystem::Default()->SyncDir(dir.generic_string());
                    if (!st.ok()) return st;
                    lsm::VersionEdit create_new;
                    create_new.AddWalGeneration(
                        lsm::VersionEdit::WalGenerationAction::kCreate, new_generation, 0);
                    st = versions.LogAndApply(&create_new, {});
                    if (!st.ok()) return st;

                    lsm::WAL::MetadataCallbacks next_callbacks;
                    next_callbacks.generation = wrong_generation
                        ? new_generation + 1 : new_generation;
                    next_callbacks.publish_segments = [](uint32_t, uint32_t) {
                        return lsm::Status::OK();
                    };
                    next_callbacks.durable_boundary = [](uint32_t, uint64_t, uint64_t) {
                        return lsm::Status::OK();
                    };
                    // 新语义：校验要求 replacement 起始序号 >= 旧代际排空后的下一序号
                    //（不得重叠）。「序号错配」现在用回退一号制造重叠。
                    const uint64_t replacement_sequence =
                        wrong_sequence ? (initial_sequence - 1) : initial_sequence;
                    auto next = std::make_unique<lsm::WAL>(new_path, true,
                        replacement_sequence, false, lsm::WAL::Tuning{}, false,
                        next_callbacks);
                    *generation = new_generation;
                    if (!next->OpenStatus().ok()) return next->OpenStatus();
                    *out = std::move(next);
                    return lsm::Status::OK();
                };

                // 新语义：直接构造一个非法 replacement（generation/序号错配），
                // 调 RetireGeneration 应返回 Corruption，旧 WAL fail-closed。
                std::unique_ptr<lsm::WAL> replacement;
                uint64_t retired_generation = 0;
                const lsm::Status create_status = create_generation(
                    2, &replacement, &new_generation);
                Check(create_status.ok() && replacement,
                    suffix + " mismatched replacement is pre-created and tracked");
                const lsm::Status reset = old_wal.RetireGeneration(
                    &replacement, &retired_generation);
                Check(!reset.ok() && replacement && retired_generation == 0,
                    suffix + " RetireGeneration rejects mismatched replacement metadata");
                Check(!old_wal.Append("after-invalid-replacement", "must-fail",
                    lsm::RecordType::kValue).ok(),
                    suffix + " old WAL remains fail-closed after validation rejection");
            }

            Check(fs::exists(old_path), suffix + " old WAL file is preserved");
            Check(fs::exists(new_path), suffix + " MANIFEST-created new WAL file is preserved");
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
                Check(reopened.Recover().ok(), suffix + " reopen MANIFEST");
                const auto generations = reopened.WalGenerations();
                const auto old_state = generations.find(old_generation);
                const auto new_state = generations.find(new_generation);
                Check(old_state != generations.end() && !old_state->second.obsolete,
                    suffix + " old generation remains replayable");
                Check(new_state != generations.end() && !new_state->second.obsolete,
                    suffix + " MANIFEST-created new generation remains retained");
                if (old_state != generations.end()) {
                    const auto boundary = old_state->second.durable_segments.find(0);
                    Check(boundary != old_state->second.durable_segments.end() &&
                        boundary->second.has_durable_boundary,
                        suffix + " old generation retains its durable boundary");
                    if (boundary != old_state->second.durable_segments.end()) {
                        lsm::WAL reader(old_path, false, 1,
                            false, lsm::WAL::Tuning{}, true);
                        std::vector<lsm::WAL::Record> records;
                        const auto recovered = reader.Recover(0, &records,
                            lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                            boundary->second.durable_size, boundary->second.last_sequence);
                        Check(recovered.ok() && records.size() == 1 &&
                            records[0].key == "old-confirmed",
                            suffix + " old acknowledged record remains recoverable");
                    }
                }
            }
            fs::remove_all(dir);
        };
        run_case("transactional_wal_reset_wrong_generation", true, false);
        run_case("transactional_wal_reset_wrong_sequence", false, true);
    }

    // ------------------------------------------------------------------------
    // case38: DB's MANIFEST callback must persist the sequence paired with the
    // exact synced bytes, and recovery must retain that sequence proof.
    // ------------------------------------------------------------------------
    void TestDbManifestDurableBoundaryStoresSequence() {
        const fs::path dir = Root() / "db_manifest_durable_sequence";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.memtable_entries = 100000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            Check(db.Put("manifest-sequence", "persisted").ok(),
                "case38 DB acknowledges the first sync_wal write");
        }
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case38 MANIFEST reopens after DB shutdown");
            const auto generations = versions.WalGenerations();
            bool found_exact_boundary = false;
            for (const auto& [generation, state] : generations) {
                (void)generation;
                const auto segment = state.durable_segments.find(0);
                if (segment != state.durable_segments.end() &&
                    segment->second.has_durable_boundary &&
                    segment->second.durable_size > 0 &&
                    segment->second.last_sequence == 1) {
                    found_exact_boundary = true;
                    break;
                }
            }
            Check(found_exact_boundary,
                "case38 MANIFEST records sequence one for the confirmed WAL byte prefix");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case46: transactional retirement must wait for an in-flight background
    // PrepareNextSegment. The background sync thread is deliberately blocked
    // while creating segment 9; retirement must not finalize until that committed
    // segment range has been published.
    // ------------------------------------------------------------------------
    void TestTransactionalWalResetWaitsForBackgroundSegmentPreparation() {
        const fs::path dir = Root() / "transactional_wal_reset_background_prepare";
        fs::remove_all(dir);
        fs::create_directories(dir);
        {
        auto plan = std::make_shared<test::FaultPlan>();
        BlockingAppendableFileSystem blocking_fs(
            lsm::FileSystem::Default(), plan, "_9.log");
        test::ScopedFileSystemOverride fs_override(&blocking_fs);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
        Check(versions.Recover().ok(),
            "case46 initialize MANIFEST");

        uint64_t old_generation = 0;
        Check(versions.NewFileNumber(&old_generation).ok(),
            "case46 reserve old generation number");
        const std::string old_path =
            (dir / ("WAL-" + std::to_string(old_generation) + ".log")).generic_string();
        std::unique_ptr<lsm::WritableFile> initial_file;
        Check(lsm::FileSystem::Default()->NewWritableFile(
            old_path, &initial_file).ok(),
            "case46 create old segment zero");
        Check(initial_file && initial_file->Sync().ok(),
            "case46 sync old segment zero");
        initial_file.reset();
        Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
            "case46 sync old generation directory entry");

        lsm::VersionEdit create;
        create.EnableWalTracking(0);
        create.SetLogNumber(old_generation);
        create.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kCreate,
            old_generation, 0);
        Check(versions.LogAndApply(&create, {}).ok(),
            "case46 commit old generation to MANIFEST");

        const auto callbacks_for = [&](uint64_t generation) {
            lsm::WAL::MetadataCallbacks callbacks;
            callbacks.generation = generation;
            callbacks.publish_segments = [&, generation](uint32_t first, uint32_t last) {
                lsm::VersionEdit edit;
                for (uint32_t segment = first; segment <= last; ++segment) {
                    edit.AddWalGeneration(
                        lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                        generation, segment);
                    if (segment == (std::numeric_limits<uint32_t>::max)()) break;
                }
                return versions.LogAndApply(&edit, {});
            };
            callbacks.durable_boundary = [&, generation](uint32_t segment,
                uint64_t size, uint64_t sequence) {
                lsm::VersionEdit edit;
                edit.AddWalDurableBoundary(generation, segment, size, sequence);
                return versions.LogAndApply(&edit, {});
            };
            return callbacks;
        };

        lsm::WAL::Tuning tuning;
        tuning.cas_leader = true;
        tuning.cas_batch_us = 100;
        tuning.sync_interval_us = 1000;
        tuning.bytes_per_sync = 16 * 1024;
        tuning.write_buffer_bytes = 4096;
        tuning.preallocate_bytes = 0;

        auto old_wal = std::make_unique<lsm::WAL>(
            old_path, false, 1, false, tuning, false,
            callbacks_for(old_generation));
        Check(old_wal->OpenStatus().ok(),
            "case46 open old tracked WAL with background sync");
        bool initial_pool_published = false;
        const auto pool_deadline = std::chrono::steady_clock::now() +
            std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < pool_deadline) {
            const auto initial_states = versions.WalGenerations();
            const auto initial_state = initial_states.find(old_generation);
            if (initial_state != initial_states.end() &&
                initial_state->second.highest_segment >= 8) {
                initial_pool_published = true;
                break;
            }
            std::this_thread::yield();
        }
        Check(initial_pool_published,
            "case46 initial segment pool is published in MANIFEST");

        Check(old_wal->Append("before-reset", "durable",
            lsm::RecordType::kValue, nullptr, false).ok(),
            "case46 append seed record");

        constexpr int kWriterCount = 4;
        constexpr int kWritesPerWriter = 512;
        std::vector<uint64_t> old_sequences;
        std::mutex old_sequences_mu;
        std::atomic<int> writer_errors{0};
        std::atomic<int> writers_ready{0};
        std::atomic<bool> release_writers{false};
        std::vector<std::thread> writers;
        writers.reserve(kWriterCount);
        for (int writer = 0; writer < kWriterCount; ++writer) {
            writers.emplace_back([&, writer] {
                const std::string value(4096, static_cast<char>('a' + writer));
                writers_ready.fetch_add(1, std::memory_order_release);
                while (!release_writers.load(std::memory_order_acquire))
                    std::this_thread::yield();
                for (int i = 0; i < kWritesPerWriter; ++i) {
                    uint64_t sequence = 0;
                    const auto status = old_wal->Append(
                        "background-reset-" + std::to_string(writer) + "-" +
                            std::to_string(i),
                        value, lsm::RecordType::kValue, &sequence, false);
                    if (!status.ok()) {
                        writer_errors.fetch_add(1, std::memory_order_relaxed);
                        break;
                    }
                    {
                        std::lock_guard<std::mutex> lock(old_sequences_mu);
                        old_sequences.push_back(sequence);
                    }
                    if ((i % 16) == 15)
                        std::this_thread::sleep_for(std::chrono::milliseconds(2));
                }
            });
        }
        const auto writer_deadline = std::chrono::steady_clock::now() +
            std::chrono::seconds(20);
        while (writers_ready.load(std::memory_order_acquire) != kWriterCount &&
            std::chrono::steady_clock::now() < writer_deadline)
            std::this_thread::yield();
        Check(writers_ready.load(std::memory_order_acquire) == kWriterCount,
            "case46 all writers reach the start barrier");
        release_writers.store(true, std::memory_order_release);

        const bool preparation_blocked =
            blocking_fs.WaitUntilBlocked(std::chrono::seconds(20));
        Check(preparation_blocked,
            "case46 background sync reaches segment-9 precreation");
        for (auto& writer : writers) writer.join();
        Check(writer_errors.load(std::memory_order_relaxed) == 0,
            "case46 writers finish all appends before retirement closes admission");
        {
            std::lock_guard<std::mutex> lock(old_sequences_mu);
            Check(old_sequences.size() == static_cast<size_t>(kWriterCount * kWritesPerWriter),
                "case46 concurrent CAS writers append before retirement");
            std::sort(old_sequences.begin(), old_sequences.end());
            Check(std::adjacent_find(old_sequences.begin(), old_sequences.end()) ==
                old_sequences.end(),
                "case46 background-sync writers receive unique sequences");
            bool old_sequences_contiguous = true;
            for (size_t i = 0; i < old_sequences.size(); ++i) {
                if (old_sequences[i] != static_cast<uint64_t>(i) + 2) {
                    old_sequences_contiguous = false;
                    break;
                }
            }
            Check(old_sequences_contiguous,
                "case46 old-generation sequences remain contiguous");
        }

        std::unique_ptr<lsm::WAL> replacement;
        uint64_t new_generation = 0;
        uint64_t retired_generation = 0;
        std::atomic<bool> reset_started{false};
        std::atomic<bool> reset_done{false};
        lsm::Status reset_status = lsm::Status::OK();

        const auto create_generation = [&](uint64_t initial_sequence,
            std::unique_ptr<lsm::WAL>* out, uint64_t* generation) -> lsm::Status {
            uint64_t number = 0;
            lsm::Status st = versions.NewFileNumber(&number);
            if (!st.ok()) return st;
            const std::string path =
                (dir / ("WAL-" + std::to_string(number) + ".log")).generic_string();
            std::unique_ptr<lsm::WritableFile> file;
            st = lsm::FileSystem::Default()->NewWritableFile(path, &file);
            if (!st.ok()) return st;
            st = file->Sync();
            if (!st.ok()) return st;
            file.reset();
            st = lsm::FileSystem::Default()->SyncDir(dir.generic_string());
            if (!st.ok()) return st;

            lsm::VersionEdit edit;
            edit.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, number, 0);
            st = versions.LogAndApply(&edit, {});
            if (!st.ok()) return st;

            auto created = std::make_unique<lsm::WAL>(
                path, false, initial_sequence, false, tuning, false,
                callbacks_for(number));
            if (!created->OpenStatus().ok()) return created->OpenStatus();
            *generation = number;
            *out = std::move(created);
            return lsm::Status::OK();
        };

        // 新语义：先用陈旧序号预建新代际，据排空后的旧序号对齐起始序号，再退役。
        const lsm::Status create_status = create_generation(
            1, &replacement, &new_generation);
        Check(create_status.ok() && replacement && new_generation != 0,
            "case46 pre-created replacement generation is open and tracked");
        uint64_t final_sequence = 1;
        {
            std::lock_guard<std::mutex> lock(old_sequences_mu);
            if (!old_sequences.empty()) final_sequence = old_sequences.back() + 1;
        }
        replacement->SetNextSequence(final_sequence);

        std::thread resetter([&] {
            reset_started.store(true, std::memory_order_release);
            reset_status = old_wal->RetireGeneration(
                &replacement, &retired_generation);
            reset_done.store(true, std::memory_order_release);
        });
        while (!reset_started.load(std::memory_order_acquire))
            std::this_thread::yield();
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        Check(!reset_done.load(std::memory_order_acquire),
            "case46 RetireGeneration waits for in-flight segment preparation before finalizing");
        blocking_fs.Release();
        resetter.join();

        Check(reset_status.ok() && replacement &&
            retired_generation == old_generation,
            "case46 transactional retirement completes after segment preparation");

        uint64_t max_old_sequence = 1;
        {
            std::lock_guard<std::mutex> lock(old_sequences_mu);
            if (!old_sequences.empty()) max_old_sequence = old_sequences.back();
        }
        if (reset_status.ok() && replacement) {
            const auto states = versions.WalGenerations();
            const auto old_state = states.find(old_generation);
            const auto new_state = states.find(new_generation);
            Check(old_state != states.end() && !old_state->second.obsolete &&
                new_state != states.end() && !new_state->second.obsolete,
                "case46 both generations remain authoritative until replay-floor commit");
            if (old_state != states.end()) {
                Check(old_state->second.highest_segment >= 16,
                    "case46 in-flight precreation publishes the complete next segment range");
                for (uint32_t segment = 0;
                    segment <= old_state->second.highest_segment; ++segment) {
                    const std::string segment_suffix = segment == 0
                        ? std::string() : "_" + std::to_string(segment);
                    const std::string filename = "WAL-" +
                        std::to_string(old_generation) + segment_suffix + ".log";
                    Check(fs::exists(dir / filename),
                        "case46 every MANIFEST-published old segment remains on disk");
                }
            }

            Check(!old_wal->Append("stale-writer", "must-fail",
                lsm::RecordType::kValue).ok(),
                "case46 stopped old WAL rejects writes after retirement");
            uint64_t next_sequence = 0;
            Check(replacement->Append("after-reset", "new-generation",
                lsm::RecordType::kValue, &next_sequence, true).ok() &&
                next_sequence == max_old_sequence + 1,
                "case46 replacement continues after all admitted old records");
            Check(replacement->StopAndSync().ok(),
                "case46 replacement final Sync succeeds");
            old_wal.reset();
            replacement.reset();

            const auto durable_states = versions.WalGenerations();
            const auto recover_generation = [&](uint64_t generation,
                uint64_t starting_sequence, size_t expected_records) {
                const auto state_it = durable_states.find(generation);
                Check(state_it != durable_states.end(),
                    "case46 recovery generation exists in MANIFEST");
                if (state_it == durable_states.end()) return starting_sequence;
                const auto& state = state_it->second;
                uint64_t last_sequence = starting_sequence;
                size_t recovered_count = 0;
                for (uint32_t segment = 0;
                    segment <= state.highest_segment; ++segment) {
                    const std::string segment_suffix = segment == 0
                        ? std::string() : "_" + std::to_string(segment);
                    const std::string filename = "WAL-" +
                        std::to_string(generation) + segment_suffix + ".log";
                    const fs::path segment_path = dir / filename;
                    Check(fs::exists(segment_path),
                        "case46 generation high-water segment exists");
                    if (!fs::exists(segment_path)) continue;

                    const auto boundary = state.durable_segments.find(segment);
                    const bool has_boundary = boundary != state.durable_segments.end() &&
                        boundary->second.has_durable_boundary;
                    const uint64_t durable_size = has_boundary
                        ? boundary->second.durable_size : 0;
                    const uint64_t durable_last_sequence = has_boundary
                        ? boundary->second.last_sequence : 0;
                    const uint64_t physical_size = fs::file_size(segment_path);
                    if (durable_size == 0) {
                        Check(physical_size == 0,
                            "case46 nonempty segment must have a durable boundary");
                        continue;
                    }

                    lsm::WAL reader(segment_path.generic_string(), false,
                        last_sequence + 1, false, lsm::WAL::Tuning{}, true);
                    std::vector<lsm::WAL::Record> records;
                    const auto recovered = reader.Recover(last_sequence, &records,
                        lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                        durable_size, durable_last_sequence);
                    Check(recovered.ok(),
                        "case46 each durable segment recovers in absolute consistency mode");
                    if (!recovered.ok()) continue;
                    bool segment_sequence_contiguous = true;
                    for (const auto& record : records) {
                        if (record.sequence != last_sequence + 1)
                            segment_sequence_contiguous = false;
                        last_sequence = record.sequence;
                        ++recovered_count;
                    }
                    Check(segment_sequence_contiguous,
                        "case46 sequence continuity spans segment boundaries");
                    Check(last_sequence == durable_last_sequence,
                        "case46 segment durable boundary matches its last recovered sequence");
                }
                Check(recovered_count == expected_records,
                    "case46 all acknowledged records recover across every segment");
                return last_sequence;
            };

            const uint64_t recovered_old_last = recover_generation(
                old_generation, 0, old_sequences.size() + 1);
            Check(recovered_old_last == max_old_sequence,
                "case46 old generation recovers through its final acknowledged sequence");
            const uint64_t recovered_new_last = recover_generation(
                new_generation, max_old_sequence, 1);
            Check(recovered_new_last == max_old_sequence + 1,
                "case46 new generation continues the global sequence without a gap");

            lsm::VersionEdit obsolete;
            obsolete.SetLogNumber(new_generation);
            obsolete.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kObsolete,
                old_generation, 0);
            Check(versions.LogAndApply(&obsolete, {}).ok(),
                "case46 old generation becomes obsolete only after replay-floor advance");
        }

        old_wal.reset();
        replacement.reset();
        blocking_fs.Release();
        }
        fs::remove_all(dir);
    }

} // namespace

    // ------------------------------------------------------------------------
    // case47: WAL Sync may succeed while MANIFEST durable-boundary Sync fails.
    // The write must fail closed; recovery resolves the uncertain MANIFEST append.
    // ------------------------------------------------------------------------
    void TestWalSyncThenManifestBoundarySyncFailure() {
        const fs::path dir = Root() / "wal_boundary_manifest_sync_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride override_fs(&injected);

        uint64_t generation = 0;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(), "case47 initialize MANIFEST");
            Check(versions.NewFileNumber(&generation).ok(),
                "case47 reserve WAL generation");

            const std::string path =
                (dir / ("WAL-" + std::to_string(generation) + ".log")).generic_string();
            std::unique_ptr<lsm::WritableFile> file;
            Check(lsm::FileSystem::Default()->NewWritableFile(path, &file).ok(),
                "case47 create WAL segment zero");
            Check(file && file->Sync().ok(), "case47 sync WAL segment zero");
            file.reset();
            Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
                "case47 sync WAL directory entry");

            lsm::VersionEdit create;
            create.EnableWalTracking(0);
            create.SetLogNumber(generation);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, generation, 0);
            Check(versions.LogAndApply(&create, {}).ok(),
                "case47 commit tracked generation");

            lsm::WAL::MetadataCallbacks callbacks;
            callbacks.generation = generation;
            callbacks.publish_segments = [](uint32_t, uint32_t) {
                return lsm::Status::OK();
            };
            callbacks.durable_boundary = [&](uint32_t segment,
                uint64_t size, uint64_t sequence) {
                lsm::VersionEdit boundary;
                boundary.AddWalDurableBoundary(generation, segment, size, sequence);
                return versions.LogAndApply(&boundary, {});
            };

            lsm::WAL wal(path, false, 1, false, lsm::WAL::Tuning{},
                false, callbacks);
            Check(wal.OpenStatus().ok(), "case47 open tracked WAL");

            // Match only MANIFEST Sync: the preceding WAL Sync must succeed.
            plan->Arm(test::FaultPoint::kSync, "MANIFEST-",
                test::FaultAction::kError);
            const auto write = wal.Append("boundary-sync-failure", "value",
                lsm::RecordType::kValue, nullptr, true);
            Check(!write.ok(), "case47 write fails when MANIFEST boundary Sync fails");
            Check(!plan->IsArmed(), "case47 MANIFEST Sync fault was consumed");
            Check(versions.CommitStateUncertain(),
                "case47 failed MANIFEST Sync marks commit state uncertain");
            Check(!wal.Append("must-remain-failed", "value",
                lsm::RecordType::kValue, nullptr, true).ok(),
                "case47 WAL remains fail-closed after uncertain boundary commit");
            Check(!wal.StopAndSync().ok(),
                "case47 StopAndSync preserves the boundary commit error");
        }

        // A Sync error is an uncertain commit, not proof that the record was
        // absent. This same-process fixture can resolve the appended bytes.
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet recovered(dir.generic_string(), opt, nullptr);
            Check(recovered.Recover().ok(),
                "case47 reopen resolves the complete appended boundary record");
            const auto states = recovered.WalGenerations();
            const auto state = states.find(generation);
            Check(state != states.end() && !state->second.obsolete,
                "case47 generation remains authoritative after reopen");
            if (state != states.end()) {
                const auto boundary = state->second.durable_segments.find(0);
                Check(boundary != state->second.durable_segments.end() &&
                    boundary->second.has_durable_boundary &&
                    boundary->second.durable_size > 0 &&
                    boundary->second.last_sequence == 1,
                    "case47 recovered MANIFEST boundary matches the synced WAL record");
                if (boundary != state->second.durable_segments.end()) {
                    lsm::WAL reader(
                        (dir / ("WAL-" + std::to_string(generation) + ".log")).generic_string(),
                        false, 1);
                    std::vector<lsm::WAL::Record> records;
                    const auto replay = reader.Recover(0, &records,
                        lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                        boundary->second.durable_size, boundary->second.last_sequence);
                    Check(replay.ok() && records.size() == 1 &&
                        records[0].sequence == 1 &&
                        records[0].key == "boundary-sync-failure" &&
                        records[0].value == "value",
                        "case47 recovered durable prefix contains exactly the synced record");
                }
            }
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case48: 模拟 transactional Reset 已提交新 generation 的 kCreate，
    // 但进程在旧 generation kObsolete / replay-floor 提交前崩溃。
    // 重开必须同时重放旧代际数据，并在新代际继续写入，不能跳过旧 WAL。
    // ------------------------------------------------------------------------
    void TestResetCrashBeforeOldGenerationRetirement() {
        const fs::path dir = Root() / "reset_crash_before_retirement";
        fs::remove_all(dir);
        fs::create_directories(dir);
        uint64_t old_generation = 0;
        uint64_t new_generation = 0;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(), "case48 initialize MANIFEST");

            Check(versions.NewFileNumber(&old_generation).ok(),
                "case48 reserve old generation");
            const std::string old_path =
                (dir / ("WAL-" + std::to_string(old_generation) + ".log")).generic_string();
            std::string old_record;
            EncodeV2(&old_record, 1, lsm::ValueType::kValue,
                "before-reset", "durable-old-generation");
            std::unique_ptr<lsm::WritableFile> old_file;
            Check(lsm::FileSystem::Default()->NewWritableFile(old_path, &old_file).ok(),
                "case48 create old generation WAL");
            Check(old_file && old_file->Append(lsm::Slice(old_record)).ok(),
                "case48 append acknowledged old-generation record");
            Check(old_file && old_file->Sync().ok(),
                "case48 sync old-generation record");
            const uint64_t old_size = old_file ? old_file->Size() : 0;
            old_file.reset();
            Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
                "case48 persist old generation directory entry");

            lsm::VersionEdit old_create;
            old_create.EnableWalTracking(0);
            old_create.SetLogNumber(old_generation);
            old_create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, old_generation, 0);
            Check(versions.LogAndApply(&old_create, {}).ok(),
                "case48 publish old generation and replay floor");
            lsm::VersionEdit old_boundary;
            old_boundary.AddWalDurableBoundary(old_generation, 0, old_size, 1);
            Check(versions.LogAndApply(&old_boundary, {}).ok(),
                "case48 publish old generation durable boundary");

            Check(versions.NewFileNumber(&new_generation).ok() &&
                new_generation > old_generation,
                "case48 reserve replacement generation");
            const std::string new_path =
                (dir / ("WAL-" + std::to_string(new_generation) + ".log")).generic_string();
            std::unique_ptr<lsm::WritableFile> new_file;
            Check(lsm::FileSystem::Default()->NewWritableFile(new_path, &new_file).ok(),
                "case48 create replacement generation WAL");
            Check(new_file && new_file->Sync().ok(),
                "case48 sync empty replacement generation");
            new_file.reset();
            Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
                "case48 persist replacement generation directory entry");
            lsm::VersionEdit new_create;
            new_create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, new_generation, 0);
            Check(versions.LogAndApply(&new_create, {}).ok(),
                "case48 commit replacement kCreate before retiring old generation");

            const auto states = versions.WalGenerations();
            const auto old_state = states.find(old_generation);
            const auto new_state = states.find(new_generation);
            Check(old_state != states.end() && !old_state->second.obsolete &&
                new_state != states.end() && !new_state->second.obsolete,
                "case48 crash image retains both generations as active");
            Check(versions.LogNumber() == old_generation,
                "case48 replay floor has not advanced past old generation");
        }

        // Destroying VersionSet above models process loss immediately after the
        // replacement generation's durable kCreate, before old-generation
        // retirement and replay-floor publication can run.
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            std::unique_ptr<lsm::DB> db;
            bool opened = true;
            try {
                db = std::make_unique<lsm::DB>(opt);
            } catch (const std::exception& e) {
                opened = false;
                Check(false, std::string("case48 DB reopen accepts pre-retirement crash image: ") + e.what());
            }
            Check(opened && db != nullptr,
                "case48 DB reopens with both active generations");
            if (db) {
                std::string value;
                const auto old_read = db->Get("before-reset", &value);
                Check(old_read.ok() && value == "durable-old-generation",
                    "case48 old generation acknowledged value survives second crash");
                Check(db->Put("after-reset", "replacement-generation-value").ok(),
                    "case48 writes resume in replacement generation");
                value.clear();
                const auto new_read = db->Get("after-reset", &value);
                Check(new_read.ok() && value == "replacement-generation-value",
                    "case48 replacement generation is writable after recovery");
                value.clear();
                const auto old_read_again = db->Get("before-reset", &value);
                Check(old_read_again.ok() && value == "durable-old-generation",
                    "case48 resumed writes do not hide old-generation data");
            }
        }
        fs::remove_all(dir);
    }



    // ------------------------------------------------------------------------
    // case49: Flush commits the SST and replay floor, then marks old WAL
    // generations obsolete before physical deletion. A failed deletion leaves
    // an orphan that recovery must ignore while preserving the flushed value.
    // ------------------------------------------------------------------------
    void TestFlushObsoleteWalDeleteFailureSurvivesReopen() {
        const fs::path dir = Root() / "flush_obsolete_wal_delete_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride fs_override(&injected);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.memtable_entries = 10000;
        opt.memtable_bytes = 4 * 1024 * 1024;
        opt.max_wal_bytes = 0;

        std::string old_wal_path;
        {
            lsm::DB db(opt);
            Check(db.Put("flush-delete-failure-key", "durable-in-sst").ok(),
                "case49 seed acknowledged value");
            std::vector<std::string> children;
            Check(lsm::FileSystem::Default()->GetChildren(dir.generic_string(),
                &children).ok(), "case49 enumerate active WAL before Flush");
            for (const auto& child : children) {
                if (child.rfind("WAL-", 0) == 0 &&
                    child.find('_') == std::string::npos &&
                    child.size() > 8 &&
                    child.compare(child.size() - 4, 4, ".log") == 0) {
                    old_wal_path = (dir / child).generic_string();
                    break;
                }
            }
            Check(!old_wal_path.empty(), "case49 locate old active generation");
            if (!old_wal_path.empty())
                plan->Arm(test::FaultPoint::kDeleteFile, old_wal_path,
                    test::FaultAction::kError);

            const lsm::Status flushed = db.Flush();
            Check(!flushed.ok(),
                "case49 Flush reports post-commit obsolete-WAL deletion failure");
            Check(!plan->IsArmed(),
                "case49 targeted obsolete-WAL deletion fault was consumed");
            if (!old_wal_path.empty())
                Check(lsm::FileSystem::Default()->FileExists(old_wal_path).ok(),
                    "case49 failed deletion leaves old WAL file intact");
        }

        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(), "case49 recover MANIFEST after deletion failure");
            bool found_obsolete = false;
            for (const auto& [generation, state] : versions.WalGenerations()) {
                if (!old_wal_path.empty() &&
                    old_wal_path.find("WAL-" + std::to_string(generation) + ".log") !=
                        std::string::npos && state.obsolete)
                    found_obsolete = true;
            }
            Check(found_obsolete,
                "case49 MANIFEST marks retained old generation obsolete before deletion");
        }

        {
            std::unique_ptr<lsm::DB> reopened;
            bool open_ok = true;
            try {
                reopened = std::make_unique<lsm::DB>(opt);
            } catch (const std::exception& e) {
                open_ok = false;
                Check(false, std::string("case49 reopen with obsolete WAL orphan: ") + e.what());
            }
            Check(open_ok && reopened != nullptr,
                "case49 database reopens while obsolete WAL orphan remains");
            if (reopened) {
                std::string value;
                const auto read = reopened->Get("flush-delete-failure-key", &value);
                Check(read.ok() && value == "durable-in-sst",
                    "case49 flushed value remains readable after obsolete WAL deletion failure");
            }
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case50: Flush must not advance the replay floor when the MANIFEST commit
    // fails after the replacement WAL generation has been created. The old WAL
    // remains authoritative and must recover the acknowledged value on reopen.
    // ------------------------------------------------------------------------
    void TestFlushManifestCommitFailureKeepsOldWalAuthoritative() {
        const fs::path dir = Root() / "flush_manifest_commit_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride fs_override(&injected);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.memtable_entries = 10000;
        opt.memtable_bytes = 4 * 1024 * 1024;
        opt.max_wal_bytes = 0;

        std::string old_wal_path;
        {
            lsm::DB db(opt);
            Check(db.Put("flush-manifest-failure-key", "durable-in-old-wal").ok(),
                "case50 seed acknowledged value");
            std::vector<std::string> children;
            Check(lsm::FileSystem::Default()->GetChildren(dir.generic_string(),
                &children).ok(), "case50 enumerate old WAL before Flush");
            for (const auto& child : children) {
                if (child.rfind("WAL-", 0) == 0 &&
                    child.find('_') == std::string::npos &&
                    child.size() > 8 &&
                    child.compare(child.size() - 4, 4, ".log") == 0) {
                    old_wal_path = (dir / child).generic_string();
                    break;
                }
            }
            Check(!old_wal_path.empty(), "case50 locate authoritative old WAL");

            // Flush first commits the replacement generation's kCreate while
            // rotating the memtable. Skip that one MANIFEST append and fail the
            // subsequent flush VersionEdit append.
            plan->ArmAfter(test::FaultPoint::kAppend, "MANIFEST-", 1,
                test::FaultAction::kError);
            const lsm::Status flushed = db.Flush();
            Check(!flushed.ok(),
                "case50 Flush reports MANIFEST append failure before replay-floor commit");
            Check(!plan->IsArmed(),
                "case50 targeted flush MANIFEST append fault was consumed");
            const std::string flush_error = flushed.ToString();
            const bool direct_append_error =
                flush_error.find("injected filesystem failure") != std::string::npos;
            const bool uncertain_manifest_error =
                flush_error.find("uncertain") != std::string::npos;
            if (!direct_append_error && !uncertain_manifest_error)
                std::printf("[case50 diagnostic] Flush returned: %s\n", flush_error.c_str());
            Check(direct_append_error || uncertain_manifest_error,
                "case50 reports the injected MANIFEST append failure or its fail-closed uncertain state");
            if (!old_wal_path.empty())
                Check(lsm::FileSystem::Default()->FileExists(old_wal_path).ok(),
                    "case50 old WAL remains present after failed flush commit");
        }

        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case50 recover MANIFEST after failed flush commit");
            Check(!old_wal_path.empty() &&
                versions.LogNumber() == std::stoull(
                    old_wal_path.substr(old_wal_path.find("WAL-") + 4,
                        old_wal_path.find(".log") -
                        (old_wal_path.find("WAL-") + 4))),
                "case50 replay floor remains at the old WAL generation");
            bool old_active = false;
            for (const auto& [generation, state] : versions.WalGenerations()) {
                if (!old_wal_path.empty() &&
                    old_wal_path.find("WAL-" + std::to_string(generation) + ".log") !=
                        std::string::npos && !state.obsolete)
                    old_active = true;
            }
            Check(old_active,
                "case50 MANIFEST keeps the old generation active after failed flush commit");
        }

        {
            std::unique_ptr<lsm::DB> reopened;
            bool open_ok = true;
            try {
                reopened = std::make_unique<lsm::DB>(opt);
            } catch (const std::exception& e) {
                open_ok = false;
                Check(false, std::string("case50 reopen after failed flush commit: ") + e.what());
            }
            Check(open_ok && reopened != nullptr,
                "case50 database reopens with the old WAL authoritative");
            if (reopened) {
                std::string value;
                const auto read = reopened->Get("flush-manifest-failure-key", &value);
                Check(read.ok() && value == "durable-in-old-wal",
                    "case50 acknowledged value is recovered from the old WAL");
            }
        }
        fs::remove_all(dir);
    }


    // ------------------------------------------------------------------------
    // case52: PL-D6 删除持久化——废弃文件删除之后必须补 SyncDir 固化目录项。
    // 场景一: obsolete WAL 删除成功但其后的 SyncDir 失败，Flush 必须上抛
    //   （数据已提交进 SST/MANIFEST，重开幂等；旧 WAL 已物理删除）。
    // 场景二: compaction 旧 SST 删除成功但其后的 SyncDir 失败仅告警——
    //   提交已完成，Compact 仍返回 OK，重开数据完整（孤儿由 Recover 兜底）。
    // ------------------------------------------------------------------------
    // 场景二装饰器: armed_ 后首次成功的 .sst 删除置 pending，下一次 SyncDir
    // 返回 IOError 并清 pending（一次性）。前台 Compact 单线程执行，
    // bg_interval_ms 拉大避免后台线程干扰，无需加锁。
    class SstDeleteSyncFailingFs final : public test::FaultInjectingFileSystem {
    public:
        using test::FaultInjectingFileSystem::FaultInjectingFileSystem;
        lsm::Status DeleteFile(const std::string& path) override {
            lsm::Status st = test::FaultInjectingFileSystem::DeleteFile(path);
            if (armed_ && st.ok() && path.size() >= 4 &&
                path.compare(path.size() - 4, 4, ".sst") == 0) {
                ++sst_deletes;
                pending_sync_fail_ = true;
            }
            return st;
        }
        lsm::Status SyncDir(const std::string& dir) override {
            if (pending_sync_fail_) {
                pending_sync_fail_ = false;
                ++injected_sync_failures;
                return lsm::Status::IOError(
                    "injected obsolete-SST directory sync failure: " + dir);
            }
            return test::FaultInjectingFileSystem::SyncDir(dir);
        }
        bool armed_ = false;
        int sst_deletes = 0;
        int injected_sync_failures = 0;
    private:
        bool pending_sync_fail_ = false;
    };

    void TestObsoleteDeletionDirectorySyncDurability() {
        // ---- 场景一: obsolete WAL 删除后 SyncDir 失败 → Flush 上抛 ----
        {
            const fs::path dir = Root() / "obsolete_wal_delete_syncdir_failure";
            fs::remove_all(dir);
            fs::create_directories(dir);
            auto plan = std::make_shared<test::FaultPlan>();
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride fs_override(&injected);

            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;
            opt.memtable_entries = 10000;
            opt.memtable_bytes = 4 * 1024 * 1024;
            opt.max_wal_bytes = 0;
            opt.bg_interval_ms = 60000;

            std::string old_wal_path;
            {
                lsm::DB db(opt);
                Check(db.Put("wal-delete-syncdir-key", "durable-in-sst").ok(),
                    "case52 seed acknowledged value");
                std::vector<std::string> children;
                Check(lsm::FileSystem::Default()->GetChildren(dir.generic_string(),
                    &children).ok(), "case52 enumerate active WAL before Flush");
                for (const auto& child : children) {
                    if (child.rfind("WAL-", 0) == 0 &&
                        child.find('_') == std::string::npos &&
                        child.size() > 8 &&
                        child.compare(child.size() - 4, 4, ".log") == 0) {
                        old_wal_path = (dir / child).generic_string();
                        break;
                    }
                }
                Check(!old_wal_path.empty(), "case52 locate old active generation");
                // Flush 路径 SyncDir 依次: 新 WAL①、SST②、obsolete WAL
                // 删除后③（PL-D6）。放过前两次，只让删除后的目录同步失败。
                plan->ArmAfter(test::FaultPoint::kSyncDir, dir.generic_string(), 2);
                const lsm::Status flushed = db.Flush();
                Check(!flushed.ok(),
                    "case52 Flush reports obsolete-WAL post-delete directory sync failure");
                Check(!plan->IsArmed(),
                    "case52 post-delete SyncDir fault was consumed");
                if (!old_wal_path.empty())
                    Check(!lsm::FileSystem::Default()->FileExists(old_wal_path).ok(),
                        "case52 old WAL was physically deleted before the sync failure");
            }
            {
                lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
                Check(versions.Recover().ok(),
                    "case52 recover MANIFEST after post-delete sync failure");
                bool found_obsolete = false;
                for (const auto& [generation, state] : versions.WalGenerations()) {
                    if (!old_wal_path.empty() &&
                        old_wal_path.find("WAL-" + std::to_string(generation) + ".log") !=
                            std::string::npos && state.obsolete)
                        found_obsolete = true;
                }
                Check(found_obsolete,
                    "case52 MANIFEST marks the deleted generation obsolete");
            }
            {
                lsm::DB reopened(opt);
                std::string value;
                const auto read = reopened.Get("wal-delete-syncdir-key", &value);
                Check(read.ok() && value == "durable-in-sst",
                    "case52 flushed value survives post-delete sync failure");
                Check(reopened.Put("wal-delete-syncdir-key2", "after-reopen").ok() &&
                    reopened.Flush().ok(),
                    "case52 reopen continues writing and flushing idempotently");
            }
            fs::remove_all(dir);
        }

        // ---- 场景二: compaction 旧 SST 删除后 SyncDir 失败 → 仅告警 ----
        {
            const fs::path dir = Root() / "obsolete_sst_delete_syncdir_failure";
            fs::remove_all(dir);
            fs::create_directories(dir);
            auto plan = std::make_shared<test::FaultPlan>();
            SstDeleteSyncFailingFs injected(lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride fs_override(&injected);

            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;
            opt.memtable_entries = 10000;
            opt.memtable_bytes = 4 * 1024 * 1024;
            opt.max_wal_bytes = 0;
            opt.bg_interval_ms = 60000;
            opt.level0_trigger = 2;
            {
                lsm::DB db(opt);
                Check(db.Put("sst-delete-syncdir-key", "v1").ok() && db.Flush().ok(),
                    "case52 first L0 SST committed");
                Check(db.Put("sst-delete-syncdir-key", "v2").ok() && db.Flush().ok(),
                    "case52 second overlapping L0 SST committed");
                injected.armed_ = true;
                const lsm::Status compacted = db.Compact();
                Check(compacted.ok(),
                    "case52 post-commit obsolete-SST sync failure is best-effort (Compact OK)");
                Check(injected.sst_deletes >= 1,
                    "case52 compaction physically deleted obsolete SST inputs");
                Check(injected.injected_sync_failures >= 1,
                    "case52 post-delete directory sync failure was actually injected");
                std::string value;
                Check(db.Get("sst-delete-syncdir-key", &value).ok() && value == "v2",
                    "case52 merged value readable in-process after sync failure");
            }
            {
                lsm::DB reopened(opt);
                std::string value;
                Check(reopened.Get("sst-delete-syncdir-key", &value).ok() && value == "v2",
                    "case52 merged value survives reopen after best-effort sync failure");
                Check(reopened.Put("sst-delete-syncdir-key2", "after-reopen").ok() &&
                    reopened.Flush().ok(),
                    "case52 reopen continues writing after best-effort sync failure");
            }
            fs::remove_all(dir);
        }
    }


    // ------------------------------------------------------------------------
    // case53 (B18): 真实 WAL 回调层的确定性乱序 durable-boundary 提交。
    // case45（test_manifest_recovery）只在 VersionSet 层直接乱序 LogAndApply；
    // 本用例走真实路径：后台 SyncLoop 封口段0 后其边界回调被测试钩子暂停，
    // 主线程在已成为活动段的段1 上显式 sync 写入并先提交段1 边界，随后释放
    // 暂停让段0 边界迟到提交。断言：提交顺序确为 [1,0]；MANIFEST 按
    // (generation,segment) 身份保持严格序列递增；重开后两段边界与全部记录
    // 完整。负例：同段 size 前进但 sequence 回退的编辑必须被拒绝且不污染状态。
    // ------------------------------------------------------------------------
    void TestWalBoundaryCallbacksCommitOutOfOrderDeterministically() {
        const fs::path dir = Root() / "wal_boundary_out_of_order_real_callbacks";
        fs::remove_all(dir);
        fs::create_directories(dir);

        // RAII：异常逃逸时也解除暂停，避免后台线程停在暂停点导致 join 挂起。
        // release=true 后即使一次性武装尚未被消费，后续任何暂停点都会立即
        // 通过（wait 谓词已真）；下一次 Pause 会重置全部标志，无跨用例泄漏。
        struct HookGuard {
            ~HookGuard() {
                lsm::WAL::ReleasePausedDurableBoundaryForTesting();
            }
        };

        uint64_t generation = 0;
        uint64_t size0 = 0, size1 = 0;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(), "case53 initialize MANIFEST");
            Check(versions.NewFileNumber(&generation).ok(),
                "case53 reserve WAL generation");

            const std::string path =
                (dir / ("WAL-" + std::to_string(generation) + ".log")).generic_string();
            std::unique_ptr<lsm::WritableFile> file;
            Check(lsm::FileSystem::Default()->NewWritableFile(path, &file).ok(),
                "case53 create WAL segment zero");
            Check(file && file->Sync().ok(), "case53 sync WAL segment zero");
            file.reset();
            Check(lsm::FileSystem::Default()->SyncDir(dir.generic_string()).ok(),
                "case53 sync WAL directory entry");

            lsm::VersionEdit create;
            create.EnableWalTracking(0);
            create.SetLogNumber(generation);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, generation, 0);
            Check(versions.LogAndApply(&create, {}).ok(),
                "case53 commit tracked generation");

            std::mutex order_mu;
            std::vector<uint32_t> commit_order;
            lsm::WAL::MetadataCallbacks callbacks;
            callbacks.generation = generation;
            callbacks.publish_segments = [&, generation](uint32_t first, uint32_t last) {
                lsm::VersionEdit edit;
                for (uint32_t segment = first; segment <= last; ++segment) {
                    edit.AddWalGeneration(
                        lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                        generation, segment);
                    if (segment == (std::numeric_limits<uint32_t>::max)()) break;
                }
                return versions.LogAndApply(&edit, {});
            };
            callbacks.durable_boundary = [&, generation](uint32_t segment,
                uint64_t size, uint64_t sequence) {
                {
                    std::lock_guard<std::mutex> lock(order_mu);
                    commit_order.push_back(segment);
                }
                lsm::VersionEdit edit;
                edit.AddWalDurableBoundary(generation, segment, size, sequence);
                return versions.LogAndApply(&edit, {});
            };

            // 纯字节阈值预算：sync_interval_us=0 时超时唤醒不封口，只有
            // unsynced>=bytes_per_sync 才触发 SealActiveSegment——封口时机
            // 完全由写入驱动，乱序窗口确定。
            lsm::WAL::Tuning tuning;
            tuning.bytes_per_sync = 1;
            lsm::WAL wal(path, false, 1, false, tuning, false, callbacks);
            Check(wal.OpenStatus().ok(), "case53 open budget-mode tracked WAL");

            HookGuard guard;
            lsm::WAL::PauseNextDurableBoundaryCommitForTesting();
            uint64_t seq_a = 0;
            Check(wal.Append("ooo-key-a", "value-a", lsm::RecordType::kValue,
                &seq_a, false).ok() && seq_a == 1,
                "case53 async write enters segment zero");
            // 非 sync 写只排空进内核并 notify；SyncLoop 因字节阈值封口段0，
            // 段1 成为活动段，段0 的边界回调停在钩子暂停点。
            const bool entered =
                lsm::WAL::WaitPausedDurableBoundaryEnteredForTesting(10000);
            Check(entered,
                "case53 segment-zero boundary callback reaches the pause point");
            if (!entered) {
                // 防挂起：武装可能尚未被消费。先置 release，之后任何暂停点
                // 都会立即通过；本用例余下断言会失败但不会死锁。
                lsm::WAL::ReleasePausedDurableBoundaryForTesting();
            }

            uint64_t seq_b = 0;
            Check(wal.Append("ooo-key-b", "value-b", lsm::RecordType::kValue,
                &seq_b, true).ok() && seq_b == 2,
                "case53 explicit-sync write lands in segment one while zero is paused");
            {
                std::lock_guard<std::mutex> lock(order_mu);
                Check(commit_order.size() == 1 && commit_order[0] == 1,
                    "case53 segment-one boundary committed first (newer-before-older)");
            }

            lsm::WAL::ReleasePausedDurableBoundaryForTesting();
            Check(wal.StopAndSync().ok(),
                "case53 late segment-zero commit and final Sync succeed");
            {
                std::lock_guard<std::mutex> lock(order_mu);
                // FinalSync 可能对活动段1 再提交一次完全相同的稳定前缀
                // （幂等重复，MANIFEST 契约允许）。核心断言：前两次提交
                // 必须是 [1,0]——后封口段先提交、前封口段迟到提交；其后
                // 只允许段1 的重复项，不允许再出现段0。
                Check(commit_order.size() >= 2 &&
                    commit_order[0] == 1 && commit_order[1] == 0,
                    "case53 deterministic out-of-order commit sequence [1,0,...]");
                bool tail_only_duplicate_one = true;
                for (size_t i = 2; i < commit_order.size(); ++i)
                    if (commit_order[i] != 1) tail_only_duplicate_one = false;
                Check(tail_only_duplicate_one,
                    "case53 post-release commits are only idempotent segment-one repeats");
            }

            const auto states = versions.WalGenerations();
            const auto state = states.find(generation);
            Check(state != states.end(), "case53 generation tracked");
            if (state != states.end()) {
                const auto b0 = state->second.durable_segments.find(0);
                const auto b1 = state->second.durable_segments.find(1);
                Check(b0 != state->second.durable_segments.end() &&
                    b0->second.has_durable_boundary &&
                    b0->second.last_sequence == 1 && b0->second.durable_size > 0,
                    "case53 late segment-zero boundary registered with sequence one");
                Check(b1 != state->second.durable_segments.end() &&
                    b1->second.has_durable_boundary &&
                    b1->second.last_sequence == 2 && b1->second.durable_size > 0,
                    "case53 early segment-one boundary registered with sequence two");
                if (b0 != state->second.durable_segments.end())
                    size0 = b0->second.durable_size;
                if (b1 != state->second.durable_segments.end())
                    size1 = b1->second.durable_size;

                // 负例：同段 size 前进但 sequence 回退——字节与序列边界必须
                // 描述同一完整记录前缀，单侧前进一律拒绝（fail-closed）。
                lsm::VersionEdit bad;
                bad.AddWalDurableBoundary(generation, 0, size0 + 1, 1);
                Check(!versions.LogAndApply(&bad, {}).ok(),
                    "case53 one-sided boundary advance is rejected");
            }
        }

        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
            Check(reopened.Recover().ok(),
                "case53 out-of-order real callbacks recover successfully");
            const auto states = reopened.WalGenerations();
            const auto state = states.find(generation);
            Check(state != states.end() && !state->second.obsolete,
                "case53 generation remains authoritative after reopen");
            if (state != states.end()) {
                const auto b0 = state->second.durable_segments.find(0);
                const auto b1 = state->second.durable_segments.find(1);
                Check(b0 != state->second.durable_segments.end() &&
                    b0->second.has_durable_boundary &&
                    b0->second.durable_size == size0 &&
                    b0->second.last_sequence == 1,
                    "case53 recovered segment-zero boundary unchanged");
                Check(b1 != state->second.durable_segments.end() &&
                    b1->second.has_durable_boundary &&
                    b1->second.durable_size == size1 &&
                    b1->second.last_sequence == 2,
                    "case53 recovered segment-one boundary unchanged");

                // 按 MANIFEST 边界逐段重放：两条记录都必须完整恢复。
                if (b0 != state->second.durable_segments.end()) {
                    lsm::WAL reader0(
                        (dir / ("WAL-" + std::to_string(generation) + ".log")).generic_string(),
                        false, 1);
                    std::vector<lsm::WAL::Record> records;
                    const auto replay = reader0.Recover(0, &records,
                        lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                        b0->second.durable_size, b0->second.last_sequence);
                    Check(replay.ok() && records.size() == 1 &&
                        records[0].sequence == 1 &&
                        records[0].key == "ooo-key-a" &&
                        records[0].value == "value-a",
                        "case53 segment-zero durable prefix replays exactly record a");
                }
                if (b1 != state->second.durable_segments.end()) {
                    lsm::WAL reader1(
                        (dir / ("WAL-" + std::to_string(generation) + "_1.log")).generic_string(),
                        false, 2);
                    std::vector<lsm::WAL::Record> records;
                    const auto replay = reader1.Recover(1, &records,
                        lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true,
                        b1->second.durable_size, b1->second.last_sequence);
                    Check(replay.ok() && records.size() == 1 &&
                        records[0].sequence == 2 &&
                        records[0].key == "ooo-key-b" &&
                        records[0].value == "value-b",
                        "case53 segment-one durable prefix replays exactly record b");
                }
            }
        }
        fs::remove_all(dir);
    }


    // 功能: CAS 自适应聚批准入边界的无时钟确定性测试。
    // 约束: 默认/旧模式保持固定窗口语义；自适应模式只在超硬件并发且
    //       非显式同步请求时等待，hardware_concurrency=0 时按 1 线程保守处理。

    // 功能: CAS follower 自旋预算的确定性边界测试，不访问时钟或共享状态。
    void TestCasCompletionSpinBudgetPolicy() {
        using lsm::wal_internal::ShouldCpuRelaxForCasCompletion;
        Check(!ShouldCpuRelaxForCasCompletion(1, 0),
            "case55 zero budget yields immediately");
        Check(!ShouldCpuRelaxForCasCompletion(1, 1),
            "case55 one-iteration budget yields on first unfinished poll");
        Check(ShouldCpuRelaxForCasCompletion(1, 4000),
            "case55 default budget relaxes at first iteration");
        Check(ShouldCpuRelaxForCasCompletion(3999, 4000),
            "case55 default budget relaxes before limit");
        Check(!ShouldCpuRelaxForCasCompletion(4000, 4000),
            "case55 default budget yields at limit");
        Check(ShouldCpuRelaxForCasCompletion(999, 1000),
            "case55 tunable budget uses exact iteration boundary");
        Check(!ShouldCpuRelaxForCasCompletion(1000, 1000),
            "case55 tunable budget yields at exact limit");
        Check(!ShouldCpuRelaxForCasCompletion(1000, 0),
            "case55 zero budget remains yield-only at later iterations");
    }

    void TestCasAdaptiveBatchAdmissionPolicy() {
        using lsm::wal_internal::ShouldWaitForCasBatch;
        Check(ShouldWaitForCasBatch(false, false, 1, 4),
            "case54 fixed mode preserves wait behavior");
        Check(ShouldWaitForCasBatch(false, true, 0, 4),
            "case54 fixed mode preserves wait even for sync request");
        Check(!ShouldWaitForCasBatch(true, false, 1, 4),
            "case54 adaptive under-subscribed writer skips wait");
        Check(!ShouldWaitForCasBatch(true, false, 4, 4),
            "case54 adaptive exact hardware concurrency skips wait");
        Check(ShouldWaitForCasBatch(true, false, 5, 4),
            "case54 adaptive oversubscribed writers wait");
        Check(!ShouldWaitForCasBatch(true, true, 64, 4),
            "case54 explicit sync request never adds adaptive wait");
        Check(!ShouldWaitForCasBatch(true, false, 1, 0),
            "case54 unknown hardware count uses one-thread floor");
        Check(ShouldWaitForCasBatch(true, false, 2, 0),
            "case54 unknown hardware count still detects oversubscription");
    }


int main(int argc, char** argv) {
    const int only = (argc > 1) ? std::atoi(argv[1]) : 0;
    if (only == 0 || only == 1) { Step("case1 clean all modes"); TestCleanAllModes(); }
    if (only == 0 || only == 2) { Step("case2 tail incomplete"); TestTailIncomplete(); }
    if (only == 0 || only == 3) { Step("case3 mid corruption"); TestMidCorruption(); }
    if (only == 0 || only == 4) { Step("case4 sequence disorder"); TestSequenceDisorder(); }
    if (only == 0 || only == 5) { Step("case5 db point-in-time"); TestDbPointInTime(); }
    if (only == 0 || only == 6) { Step("case6 db absolute"); TestDbAbsolute(); }
    if (only == 0 || only == 7) { Step("case7 db default only"); TestDbDefaultOnly(); }
    if (only == 0 || only == 8) { Step("case8 sequence exhaustion"); TestSequenceExhaustion(); }
    if (only == 0 || only == 9) { Step("case9 CAS append exception"); TestCasAppendException(); }
    if (only == 0 || only == 10) { Step("case10 legacy leader append exception"); TestLegacyLeaderAppendException(); }
    if (only == 0 || only == 11) { Step("case11 legacy producer allocation failure"); TestLegacyProducerAllocationFailure(); }
    if (only == 0 || only == 12) { Step("case12 DB pre-sequence allocation failure"); TestDbPreSequenceWalAllocationFailureDoesNotFreeze(); }
    if (only == 0 || only == 13) { Step("case13 DB completion reservation failure"); TestDbCompletionReservationFailureDoesNotEscapeOrFreeze(); }
    if (only == 0 || only == 14) { Step("case14 DB completion watermark publication failure"); TestCompletionWatermarkFailureAfterSlotReleaseFreezesAndRecovers(); }
    if (only == 0 || only == 15) { Step("case15 CAS batch pre-sequence allocation failure"); TestCasAppendBatchPreSequenceAllocationFailureIsRetryable(); }
    if (only == 0 || only == 16) { Step("case16 zero sequence rejected"); TestZeroSequenceRejected(); }
    if (only == 0 || only == 17) { Step("case17 cross-generation sequence regression rejected"); TestDbRejectsCrossGenerationSequenceRegression(); }
    if (only == 0 || only == 18) { Step("case18 56-bit sequence sentinel rejected"); TestInternalKeySequenceSentinelRejected(); }
    if (only == 0 || only == 19) { Step("case19 last assignable sequence persists through SST"); TestLastAssignableSequenceSurvivesFlushAndReopen(); }
    if (only == 0 || only == 20) { Step("case20 no-argument Reset fails closed"); TestNoArgumentResetFailsClosedPreservingSegments(); }
    if (only == 0 || only == 21) { Step("case21 reject non-canonical WAL filenames"); TestNonCanonicalWalNamesRejected(); }
    if (only == 0 || only == 22) { Step("case22 WAL segment index exhaustion does not wrap"); TestWalSegmentIndexExhaustionDoesNotWrap(); }
    if (only == 0 || only == 23) { Step("case23 no-argument Reset fails closed during segment preparation"); TestNoArgumentResetFailsClosedDuringSegmentPreparation(); }
    if (only == 0 || only == 31) { Step("case31 SyncLoop exception still final-syncs WAL"); TestSyncLoopExceptionStillFinalSyncs(); }
    if (only == 0 || only == 32) { Step("case32 DB rotation checks old WAL final Sync status"); TestDbRotationChecksOldWalFinalSync(); }
    if (only == 0 || only == 33) { Step("case33 reject torn non-final WAL segment"); TestDbRejectsTornNonFinalWalSegment(); }
    if (only == 0 || only == 24) { Step("case24 no-argument Reset does not attempt directory sync"); TestNoArgumentResetDoesNotAttemptDirectorySync(); }
    if (only == 0 || only == 25) { Step("case25 reject missing middle WAL segment"); TestDbRejectsMissingMiddleWalSegment(); }
    if (only == 0 || only == 26) { Step("case26 NewAppendableFile AppendAt offset semantics"); TestAppendAtOnAppendableFileHonorsOffset(); }
    if (only == 0 || only == 27) { Step("case27 no-argument Reset from nonzero segment fails closed"); TestNoArgumentResetFromNonzeroSegmentFailsClosed(); }
    if (only == 0 || only == 28) { Step("case28 failed active WAL open does not precreate segments"); TestFailedActiveWalOpenDoesNotPrecreateSegments(); }
    if (only == 0 || only == 29) { Step("case29 WAL tail truncation is synced"); TestWalTailTruncateSyncFailure(); }
    if (only == 0 || only == 30) { Step("case30 reject missing legacy WAL with later generation present"); TestDbRejectsMissingLegacyWalWithLaterGenerationPresent(); }
    if (only == 0 || only == 34) { Step("case34 fresh empty database skips synthetic WAL probe"); TestFreshEmptyDatabaseSkipsSyntheticWalProbe(); }
    if (only == 0 || only == 35) { Step("case35 MANIFEST durable boundary constrains WAL recovery"); TestManifestDurableBoundaryConstrainsWalRecovery(); }
    if (only == 0 || only == 36) { Step("case36 WAL metadata callbacks and sticky failure"); TestWalMetadataCallbacksAndStickyFailure(); }
    if (only == 0 || only == 37) { Step("case37 WAL durable boundaries track exact sequences"); TestWalDurableBoundaryTracksExactSequence(); }
    if (only == 0 || only == 38) { Step("case38 DB MANIFEST durable boundary stores sequence"); TestDbManifestDurableBoundaryStoresSequence(); }
    if (only == 0 || only == 39) { Step("case39 transactional WAL retirement uses MANIFEST generation anchor"); TestTransactionalWalResetUsesManifestGenerationAnchor(); }
    if (only == 0 || only == 40) { Step("case40 transactional retirement stops on old final Sync failure"); TestTransactionalWalResetStopsOnOldFinalSyncFailure(); }
    if (only == 0 || only == 41) { Step("case41 transactional retirement from nonzero active segment"); TestTransactionalWalResetFromNonzeroSegment(); }
    if (only == 0 || only == 42) { Step("case42 transactional retirement uncertain MANIFEST kCreate Append/Sync"); TestTransactionalWalResetManifestCreateUncertain(); }
    if (only == 0 || only == 43) { Step("case43 transactional retirement creation preparation failures"); TestTransactionalWalResetFactoryPreparationFailures(); }
    if (only == 0 || only == 44) { Step("case44 transactional retirement rejects mismatched replacement"); TestTransactionalWalResetRejectsMismatchedReplacement(); }
    if (only == 0 || only == 45) { Step("case45 reject WAL sequence holes"); TestDbRejectsWalSequenceGap(); }
    if (only == 0 || only == 46) { Step("case46 transactional retirement waits for background segment preparation"); TestTransactionalWalResetWaitsForBackgroundSegmentPreparation(); }
    if (only == 0 || only == 47) { Step("case47 WAL Sync then MANIFEST boundary Sync failure"); TestWalSyncThenManifestBoundarySyncFailure(); }
    if (only == 0 || only == 48) { Step("case48 Reset crash before old generation retirement"); TestResetCrashBeforeOldGenerationRetirement(); }
    if (only == 0 || only == 49) { Step("case49 Flush obsolete WAL deletion failure survives reopen"); TestFlushObsoleteWalDeleteFailureSurvivesReopen(); }
    if (only == 0 || only == 50) { Step("case50 Flush MANIFEST commit failure keeps old WAL authoritative"); TestFlushManifestCommitFailureKeepsOldWalAuthoritative(); }
    if (only == 0 || only == 51) { Step("case51 reject missing highest published WAL segment"); TestDbRejectsMissingHighestWalSegment(); }
    if (only == 0 || only == 52) { Step("case52 obsolete deletion directory sync durability"); TestObsoleteDeletionDirectorySyncDurability(); }
    if (only == 0 || only == 53) { Step("case53 deterministic out-of-order durable-boundary callbacks"); TestWalBoundaryCallbacksCommitOutOfOrderDeterministically(); }
    if (only == 0 || only == 54) { Step("case54 adaptive CAS batch admission policy"); TestCasAdaptiveBatchAdmissionPolicy(); }
    if (only == 0 || only == 55) { Step("case55 CAS completion spin budget policy"); TestCasCompletionSpinBudgetPolicy(); }
    std::printf("\n%s (%d failures)\n", g_failures == 0 ? "ALL PASSED" : "FAILED", g_failures);
    return g_failures == 0 ? 0 : 1;
}
