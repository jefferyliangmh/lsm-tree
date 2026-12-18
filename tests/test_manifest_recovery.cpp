// ============================================================================
// 文件: tests/test_manifest_recovery.cpp
// 模块: MANIFEST 恢复策略专项验证（lsm_manifest_recovery_test，生产化 B.5）
//
// 覆盖两种恢复策略在各类损坏形态下的行为契约：
//   kStrict（默认=现行为）: 任何尾部半写报 Corruption，拒绝打开，绝不改文件。
//   kTruncateTail: 尾部半写先全量备份 MANIFEST-<n>.corrupt-bak（备份失败拒绝
//     修复），再截断到最后完整记录继续恢复；中部损坏仍报错，绝不静默丢弃。
//
// 各 case 守护点:
//   case1: 干净库两模式均可开；Options JSON 序列化/解析新字段往返与未知值报错。
//   case2: 尾部半写——strict 拒开且不改文件 / truncate-tail 备份+截断+数据可读，
//          备份字节=修复前原始字节，修复后 strict 可开、可续写、再重启可读。
//   case3: 中部 CRC 损坏——两模式都拒开且文件字节不变。
//   case4: 备份写失败注入（kAppend ".corrupt-bak"）——拒绝修复、原文件不变；
//          故障消耗后重试修复成功。
//   case5: 尾部半写三变体（头不足 4B / v2 头缺 CRC / 头+CRC 缺载荷）均可修复。
//   case6: 全垃圾 MANIFEST（零完整记录）——两模式都拒开，不做修复不建备份。
//   case7: CURRENT Rename 失败——编辑已落旧 MANIFEST，Flush 仍成功并可继续写。
//   case8: CURRENT Rename 后 SyncDir 失败——提交状态不确定，拒绝新写，但已
//          提交数据在进程内及重开后均可读。
//   case9: MANIFEST Append 抛异常——转换为 IOError、冻结后续提交，重开从 WAL 恢复。
//   case10: durable SST/MANIFEST 提交后 RCU 安装抛 bad_alloc——旧读视图仍有效，DB 冻结，
//           重开后从已提交 SST 恢复完整数据。
//   case11: hazard slot / TLS-node 注册分配失败——GetReadView 回退慢路径且数据可读。
//   case12: 候选 Version 在 MANIFEST Append 前分配失败——旧视图/MANIFEST 不变，
//           immutable 保留可重试，后续写入与重开数据完整。
//   case13: CURRENT Rename 后 SyncDir 抛异常——状态冻结、旧视图可读，重开后数据完整。
//   case14: MANIFEST Append 完整写入后抛异常——提交不确定，保留 WAL/SST 并重开恢复。
//   case15: RCU Purge 准备分配失败——旧视图仍留在回收队列，后续重试成功。
//   case16: MANIFEST 新增/删除条目层号负数或超出 max_levels——恢复必须拒绝，不能越界访问。
//   case17: CRC 正确但长度前缀大于载荷剩余字节——安全拒绝，不做越界指针运算。
//   case18: MANIFEST LastSequence 超过 SST internal key 的 56 位可表达范围——拒绝恢复。
//   case19: MANIFEST 记录的 SST file number/size 必须与磁盘实际文件一致。
//   case20: LastSequence 在合法 CRC 记录中回退——恢复必须拒绝，不得重新分配旧序列号。
//   case21: LogNumber 在合法 CRC 记录中回退——恢复必须拒绝，不得重新扫描过期 WAL。
//   case23: DeleteFile 的 level 必须与 live SST 元数据一致，错误层号不能静默删文件。
//   case24: VersionEdit 单例 tag 不允许重复，v2 记录不能只有版本字节没有 edit。
//   case25: MANIFEST 不允许重复删除或重复添加同一 live SST file number。
//   case26: SST file number zero is rejected in both AddFile and DeleteFile.
//   case27: backup directory entry must be synced before truncating the original MANIFEST.
//   case28: MANIFEST tail truncation must be synced before recovery succeeds.
//   case29: CRC-valid MANIFEST SST ranges that exclude real data/meta keys are rejected;
//           conservative wider user-key bounds remain backward-compatible.
//   case30: Runtime LogAndApply rejects a narrowed range before MANIFEST append/publication.
//   case31: MANIFEST boundary type tags and same-user internal-key ordering are validated;
//           an empty SST cannot be registered as a live file.
//   case32: Empty user key, single-entry SST and metadata-only SST ranges remain valid.
//   case33: WAL metadata VersionEdit tags round-trip and reject malformed encodings.
//   case34: WAL generation state machine survives MANIFEST snapshot rewrite/recovery.
//   case35-38: tracked WAL high-water, orphan numbering, legacy cutoff and file-number snapshot cases.
//   case39: A legacy WAL-only directory without CURRENT still replays acknowledged data
//           via the explicit migration API (ordinary Open is fail-closed, WAL-D2).
//   case40-43: WAL snapshot/base-image position and replay-floor transition invariants.
//   case44: Durable sequence boundaries strictly increase across segments and generations.
//   case45: Out-of-order Sync callbacks remain valid when the resulting replay order is monotonic.
//   case46: WAL high-water and durable boundary survive a failed CURRENT rename during snapshot rewrite.
//   case47: WAL metadata survives CURRENT rename followed by an uncertain directory Sync.
//   case48: WAL-D2 legacy migration matrix: ordinary Open refuses, read-only rescues,
//           explicit migration preserves data, ordinary reopen works after migration.
//   case49: Migration API is idempotent on an already-tracked database.
//   case50: MF-D1 orphan MANIFEST cleanup on reopen; current MANIFEST and
//           .corrupt-bak repair backups are never deleted; orphan SST cleanup intact.
//   case51: MF-D3 DeleteFile of a nonexistent SST number is rejected by both
//           MANIFEST replay folding and runtime LogAndApply (fail-closed).
//   case52: B16 sampled open/commit-time sequence cross-check: tag6 below an
//           on-disk record or MANIFEST LastSequence below a sampled record is
//           rejected; consistent metadata opens and runtime commit agrees.
// 注意事项: 可传 argv[1]=1..52 单跑某个 case；默认全跑。MANIFEST v2 常量与
//           version_set.cpp 保持一致（测试侧独立编码，验证恢复解析鲁棒性）。
// ============================================================================
#include "lsm/db.h"
#include "lsm/internal_key.h"
#include "lsm/options.h"
#include "lsm/options_json.h"
#include "lsm/version_edit.h"
#include "lsm/crc32c.h"
#include "lsm/sstable.h"
#include "lsm/version.h"
#include "lsm/version_set.h"
#include "lsm/wal.h"
#include "test_support.h"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <vector>

namespace fs = std::filesystem;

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

    // Dynamic scenario labels are assembled from test-case names. Keep the
    // string alive for the complete diagnostic call instead of forcing callers
    // to take c_str() on temporary concatenation expressions.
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
            : fs::temp_directory_path() / "lsm_manifest_recovery_tests";
        fs::create_directories(root);
        return root;
    }

    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // 功能: 整文件读入字节串（不存在返回空串；测试文件都很小）。
    std::string ReadBytes(const fs::path& path) {
        std::ifstream in(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in),
            std::istreambuf_iterator<char>());
    }

    // 功能: 向文件末尾追加原始字节（构造尾部半写/损坏用）。
    void AppendBytes(const fs::path& path, const std::string& bytes) {
        std::ofstream app(path, std::ios::binary | std::ios::app);
        app.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }

    // 功能: 读 CURRENT 定位当前 MANIFEST 路径（内容一行 "MANIFEST-<号>"）。
    fs::path ManifestPath(const fs::path& dir) {
        std::string name = ReadBytes(dir / "CURRENT");
        while (!name.empty() && (name.back() == '\n' || name.back() == '\r'))
            name.pop_back();
        return dir / name;
    }

    // 功能: 建一个已 Flush 的干净库（N 个键进 SST，MANIFEST 含快照+flush 记录）。
    void MakeFlushedDb(const fs::path& dir, int n) {
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;  // 大表，避免自动轮转干扰
        lsm::DB db(opt);
        for (int i = 0; i < n; ++i) db.Put(Key(i), Val(i));
        auto st = db.Flush();
        Check(st.ok(), "建库 Flush 成功");
    }

    // 功能: 校验 dir 库中前 n 个键全部可读且值正确。
    void CheckKeys(lsm::DB& db, int n, const char* what) {
        std::string got;
        bool ok = true;
        for (int i = 0; i < n; ++i) {
            auto st = db.Get(Key(i), &got);
            if (!st.ok() || got != Val(i)) { ok = false; break; }
        }
        Check(ok, what);
    }

    // 功能: 以指定 MANIFEST 恢复模式尝试开库；返回是否构造成功（拒开=抛异常）。
    bool TryOpen(const fs::path& dir, lsm::ManifestRecoveryMode mode) {
        try {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            opt.manifest_recovery_mode = mode;
            lsm::DB db(opt);
            return true;
        } catch (const std::exception&) {
            return false;
        }
    }

    // ------------------------------------------------------------------------
    // MANIFEST v2 记录编码（测试侧独立实现，常量与 version_set.cpp 一致）：
    //   [u32 长度|0x80000000][u32 crc32c(payload)][1B 版本=2][edit 载荷]
    // ------------------------------------------------------------------------
    constexpr uint32_t kManifestFlag = 0x80000000u;

    void PutU32LE(std::string* out, uint32_t v) {
        for (unsigned s = 0; s < 32; s += 8)
            out->push_back(static_cast<char>((v >> s) & 0xFF));
    }

    // 编码一条完整 v2 记录（edit 载荷来自 VersionEdit::Encode）。
    std::string EncodeRecord(const lsm::VersionEdit& edit) {
        std::string payload(1, static_cast<char>(2));
        payload.append(edit.Encode());
        std::string record;
        PutU32LE(&record, static_cast<uint32_t>(payload.size()) | kManifestFlag);
        PutU32LE(&record, lsm::CRC32C::Compute(payload.data(), payload.size()));
        record.append(payload);
        return record;
    }

    // ------------------------------------------------------------------------
    // case1: 干净库两模式均可开；JSON 新字段往返与未知值报错。
    // ------------------------------------------------------------------------
    void TestCleanAndJson() {
        const fs::path dir = Root() / "clean";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 5);
        Check(TryOpen(dir, lsm::ManifestRecoveryMode::kStrict), "case1 干净库 strict 可开");
        Check(TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail), "case1 干净库 truncate-tail 可开");

        // JSON: 默认序列化含 strict；替换后解析回 truncate-tail；未知值报错。
        // 定位用「键名+strict」组合串，避免误命中其他字段的同名字面量。
        lsm::Options opt;
        const std::string text = lsm::options_json::Serialize(opt);
        // Serialize 输出格式为「键: 值」（冒号后带空格），定位串须一致。
        const std::string from = "\"manifest_recovery_mode\": \"strict\"";
        const size_t pos = text.find(from);
        Check(pos != std::string::npos, "case1 JSON 序列化含 manifest_recovery_mode=strict");
        lsm::Options parsed;
        std::string err;
        if (pos != std::string::npos) {
            std::string replaced = text;
            replaced.replace(pos, from.size(), "\"manifest_recovery_mode\": \"truncate-tail\"");
            Check(lsm::options_json::Deserialize(replaced, &parsed, &err) &&
                  parsed.manifest_recovery_mode == lsm::ManifestRecoveryMode::kTruncateTail,
                  "case1 JSON 解析 truncate-tail 往返一致");
            std::string bad = text;
            bad.replace(pos, from.size(), "\"manifest_recovery_mode\": \"bogus\"");
            Check(!lsm::options_json::Deserialize(bad, &parsed, &err) &&
                  err.find("manifest_recovery_mode") != std::string::npos,
                  "case1 JSON 未知模式报错");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case2: 尾部半写全流程——strict 拒开不改文件；truncate-tail 备份+截断+
    //        数据可读；修复后 strict 可开、可续写、再重启可读。
    // ------------------------------------------------------------------------
    void TestTailRepair() {
        const fs::path dir = Root() / "tail";
        fs::remove_all(dir);
        constexpr int N = 5;
        MakeFlushedDb(dir, N);
        const fs::path manifest = ManifestPath(dir);
        // 追加 2 字节垃圾：长度头不足 4B，构成尾部半写。
        AppendBytes(manifest, std::string("\x01\x02", 2));
        const std::string original = ReadBytes(manifest);

        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict), "case2 strict 尾部半写拒开");
        Check(ReadBytes(manifest) == original, "case2 strict 拒开后文件字节不变");
        Check(!fs::exists(manifest.generic_string() + ".corrupt-bak"), "case2 strict 不建备份");

        Check(TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail), "case2 truncate-tail 修复后可开");
        const std::string backup = ReadBytes(fs::path(manifest.generic_string() + ".corrupt-bak"));
        Check(backup == original, "case2 备份字节=修复前原始字节");
        const std::string repaired = ReadBytes(manifest);
        Check(repaired.size() == original.size() - 2, "case2 MANIFEST 截断到最后完整记录");
        Check(repaired == original.substr(0, original.size() - 2), "case2 截断保留前缀逐字节一致");

        // 修复后的库用 strict 也能开（文件已干净），且数据完整。
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kStrict;
            lsm::DB db(opt);
            CheckKeys(db, N, "case2 修复后 strict 重开数据全部可读");
            auto st = db.Put(Key(N), Val(N));
            Check(st.ok(), "case2 修复后可继续写入");
            st = db.Flush();
            Check(st.ok(), "case2 续写后 Flush 成功");
        }
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::DB db(opt);
            std::string got;
            auto st = db.Get(Key(N), &got);
            Check(st.ok() && got == Val(N), "case2 续写数据再次重启后可读");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case3: 中部 CRC 损坏——两模式都拒开且文件字节不变（绝不静默丢弃）。
    // ------------------------------------------------------------------------
    void TestMiddleCorruption() {
        const fs::path dir = Root() / "middle";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 4);
        const fs::path manifest = ManifestPath(dir);
        std::string data = ReadBytes(manifest);
        // 首条记录: [u32 len|flag][u32 crc][1B 版本][edit...]。翻转载荷中部一字节
        //（偏移 10，越过版本字节），CRC 必不符；其后还有 flush 记录，属中部损坏。
        Check(data.size() > 16, "case3 MANIFEST 足够长");
        data[10] = static_cast<char>(data[10] ^ 0xFF);
        { std::ofstream out(manifest, std::ios::binary | std::ios::trunc); out.write(data.data(), static_cast<std::streamsize>(data.size())); }

        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict), "case3 strict 中部损坏拒开");
        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail), "case3 truncate-tail 中部损坏也拒开");
        Check(ReadBytes(manifest) == data, "case3 两模式拒开后文件字节不变");
        Check(!fs::exists(manifest.generic_string() + ".corrupt-bak"), "case3 中部损坏不建备份");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case4: 备份写失败注入——拒绝修复、原文件不变；故障消耗后重试成功。
    // ------------------------------------------------------------------------
    void TestBackupFailure() {
        const fs::path dir = Root() / "bakfail";
        fs::remove_all(dir);
        constexpr int N = 3;
        MakeFlushedDb(dir, N);
        const fs::path manifest = ManifestPath(dir);
        AppendBytes(manifest, std::string("\x01\x02", 2));
        const std::string original = ReadBytes(manifest);

        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
        {
            test::ScopedFileSystemOverride override_fs(&injected);
            // 只对备份文件的 Append 注入一次失败（".corrupt-bak" 子串精确命中）。
            plan->Arm(test::FaultPoint::kAppend, ".corrupt-bak");
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail),
                  "case4 备份写失败拒绝修复（拒开）");
            Check(!plan->IsArmed(), "case4 故障确已触发消耗");
        }
        Check(ReadBytes(manifest) == original, "case4 拒绝修复后原文件字节不变");

        // 故障已消耗（一次性），重试修复应成功且数据可读。
        Check(TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail), "case4 重试修复成功");
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::DB db(opt);
            CheckKeys(db, N, "case4 重试修复后数据全部可读");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case27: Backup contents and its directory entry must be durable before
    // truncating the only original MANIFEST copy.
    // ------------------------------------------------------------------------
    void TestBackupDirectorySyncFailure() {
        const fs::path dir = Root() / "backup_dir_sync_failure";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 3);
        const fs::path manifest = ManifestPath(dir);
        AppendBytes(manifest, std::string("\x01\x02", 2));
        const std::string original = ReadBytes(manifest);

        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
        {
            test::ScopedFileSystemOverride override_fs(&injected);
            plan->Arm(test::FaultPoint::kSyncDir, dir.generic_string());
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail),
                "case27 backup directory sync failure rejects tail repair");
            Check(!plan->IsArmed(), "case27 directory sync failure was consumed");
        }
        Check(ReadBytes(manifest) == original,
            "case27 original MANIFEST remains byte-identical when backup dir sync fails");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case28: A successful truncate is not a successful repair until its new
    // file length has been synced on POSIX as well as Windows.
    // ------------------------------------------------------------------------
    void TestManifestTailTruncateSyncFailure() {
        const fs::path dir = Root() / "manifest_truncate_sync_failure";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 3);
        const fs::path manifest = ManifestPath(dir);
        AppendBytes(manifest, std::string("\x01\x02", 2));
        const std::string original = ReadBytes(manifest);
        const std::string backup_path = manifest.generic_string() + ".corrupt-bak";

        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
        {
            test::ScopedFileSystemOverride override_fs(&injected);
            plan->ArmAfter(test::FaultPoint::kSync, manifest.filename().generic_string(), 1);
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail),
                "case28 manifest truncate Sync failure rejects recovery");
            Check(!plan->IsArmed(), "case28 truncate Sync failure was consumed");
        }
        Check(ReadBytes(backup_path) == original,
            "case28 durable backup preserves the complete pre-repair MANIFEST");
        Check(ReadBytes(manifest).size() == original.size() - 2,
            "case28 truncation occurred but recovery did not report success before Sync");
        Check(TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case28 a later strict open accepts the now-truncated complete MANIFEST");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case5: 尾部半写三变体均可修复——头不足 4B / v2 头缺 CRC / 头+CRC 缺载荷。
    // ------------------------------------------------------------------------
    void TestTailVariants() {
        // 变体构造器: 返回要追加的残缺字节。
        struct Variant { const char* name; std::string junk; };
        std::string header_only;
        PutU32LE(&header_only, 100u | kManifestFlag);           // 完整长度头，缺 CRC
        std::string header_crc = header_only;
        PutU32LE(&header_crc, 0xDEADBEEFu);                     // 头+CRC，缺载荷
        const Variant variants[] = {
            { "头不足4B", std::string("\xAA\xBB\xCC", 3) },
            { "v2头缺CRC", header_only },
            { "头CRC缺载荷", header_crc },
        };
        int idx = 0;
        for (const auto& v : variants) {
            const fs::path dir = Root() / ("variant" + std::to_string(idx++));
            fs::remove_all(dir);
            MakeFlushedDb(dir, 3);
            const fs::path manifest = ManifestPath(dir);
            AppendBytes(manifest, v.junk);
            const std::string original = ReadBytes(manifest);
            char label[128];
            std::snprintf(label, sizeof(label), "case5 [%s] strict 拒开", v.name);
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict), label);
            std::snprintf(label, sizeof(label), "case5 [%s] truncate-tail 修复后可开", v.name);
            Check(TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail), label);
            std::snprintf(label, sizeof(label), "case5 [%s] 截断长度正确", v.name);
            Check(ReadBytes(manifest).size() == original.size() - v.junk.size(), label);
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                lsm::DB db(opt);
                std::snprintf(label, sizeof(label), "case5 [%s] 数据全部可读", v.name);
                CheckKeys(db, 3, label);
            }
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case6: 全垃圾 MANIFEST（零完整记录）——两模式都拒开，不修复不建备份。
    // ------------------------------------------------------------------------
    void TestNoValidRecords() {
        const fs::path dir = Root() / "garbage";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 2);
        const fs::path manifest = ManifestPath(dir);
        const std::string junk("\x01\x02\x03", 3);
        { std::ofstream out(manifest, std::ios::binary | std::ios::trunc); out.write(junk.data(), 3); }
        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict), "case6 strict 零记录拒开");
        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kTruncateTail), "case6 truncate-tail 零记录也拒开");
        Check(ReadBytes(manifest) == junk, "case6 拒开后文件字节不变");
        Check(!fs::exists(manifest.generic_string() + ".corrupt-bak"), "case6 零记录不建备份");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case7: 快照重写时 CURRENT 切换失败。编辑已经 Sync 进旧 MANIFEST，
    // Flush 必须成功且不得删掉新 SST；之后还能继续写入并重开读回。
    // ------------------------------------------------------------------------
    void TestSnapshotRenameFailureKeepsData() {
        const fs::path dir = Root() / "snapshot_rename_fail";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.manifest_compaction_records = 6;   // bootstrap snapshot/reservation/create + Put boundary + rotation create + SST edit
        opt.manifest_compaction_bytes = 0;
        opt.file_number_reservation_size = 64;
        opt.write_buffer_bytes = 0;
        {
            lsm::DB db(opt);
            auto plan = std::make_shared<test::FaultPlan>();
            plan->Arm(test::FaultPoint::kRenameFile, "CURRENT");
            // ScopedFileSystemOverride 不接管指针。注入器放在 db 之后：
            // 析构先还原默认文件系统，再销毁注入器，最后才析构 DB。
            // 否则 new 出来的注入器在进程退出时被 LSan 记成泄漏。
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);
            Check(db.Put(Key(0), Val(0)).ok(), "case7 写入成功");
            Check(db.Flush().ok(), "case7 CURRENT 切换失败后 flush 仍成功");
            Check(!plan->IsArmed(), "case7 故障已命中");
            std::string got;
            Check(db.Get(Key(0), &got).ok() && got == Val(0), "case7 提交后进程内可读");
            Check(db.Put(Key(1), Val(1)).ok() && db.Flush().ok(), "case7 失败后仍可继续提交");
        }
        {
            lsm::DB db(opt);
            CheckKeys(db, 2, "case7 重开两键都在");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case8: CURRENT Rename 已成功，但其后的 SyncDir 失败。新旧 CURRENT
    // 在崩溃后的持久性无法确定，因此当前实例必须 fail-closed；已同步的
    // MANIFEST edit 与 SST 仍应保证数据在当前进程及重开后完整可读。
    // ------------------------------------------------------------------------
    void TestSnapshotDirectorySyncFailureRequiresReopen() {
        const fs::path dir = Root() / "snapshot_syncdir_fail";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.manifest_compaction_records = 6;
        opt.manifest_compaction_bytes = 0;
        opt.file_number_reservation_size = 64;
        opt.write_buffer_bytes = 0;
        {
            lsm::DB db(opt);
            auto plan = std::make_shared<test::FaultPlan>();
            // Flush 路径依次 SyncDir：新 WAL、SST、快照 MANIFEST、CURRENT。
            // 放过前三次，只让 CURRENT Rename 之后的目录同步失败。
            plan->ArmAfter(test::FaultPoint::kSyncDir, dir.generic_string(), 3);
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);
            Check(db.Put(Key(0), Val(0)).ok(), "case8 写入成功");
            const lsm::Status flush = db.Flush();
            Check(!flush.ok(), "case8 CURRENT Rename 后 SyncDir 失败应报告不确定");
            Check(!plan->IsArmed(), "case8 目标 SyncDir 故障已命中");
            std::string got;
            Check(db.Get(Key(0), &got).ok() && got == Val(0),
                "case8 状态冻结前已提交数据在进程内可读");
            Check(!db.Put(Key(1), Val(1)).ok(),
                "case8 提交状态不确定后拒绝新写");
        }
        {
            lsm::DB db(opt);
            std::string got;
            const lsm::Status st = db.Get(Key(0), &got);
            Check(st.ok() && got == Val(0), "case8 重开后已提交数据完整可读");
            Check(db.Get(Key(1), &got).IsNotFound(),
                "case8 被拒绝的新写没有进入恢复结果");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case9: MANIFEST Append 抛出 C++ 异常。Append 可能已触碰文件后才抛出，
    // 因此必须转换为 IOError 并冻结提交；不能让异常逃逸后继续复用该日志。
    // 本注入器在真实 Append 前抛出，重开应从仍保留的 WAL 恢复完整写入。
    // ------------------------------------------------------------------------
    void TestManifestAppendExceptionRequiresReopen() {
        const fs::path dir = Root() / "manifest_append_exception";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.write_buffer_bytes = 0;
        opt.memtable_entries = 100000;
        opt.file_number_reservation_size = 64;
        {
            auto plan = std::make_shared<test::FaultPlan>();
            // The MANIFEST WritableFile is opened during DB construction, so
            // install the decorator first. Arm only after Open/Recover completes
            // to target the next runtime MANIFEST append, not initialization.
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);
            {
                lsm::DB db(opt);
                Check(db.Put(Key(0), Val(0)).ok(), "case9 WAL 写入成功");
                // Put 的 durable-boundary MANIFEST append 是协议的一部分；
                // 跳过 rotation generation-create append，在 flush VersionEdit 处注入。
                plan->ArmAfter(test::FaultPoint::kAppend, "MANIFEST-", 1,
                    test::FaultAction::kThrowException);
                const lsm::Status flush = db.Flush();
                Check(!flush.ok(), "case9 MANIFEST Append 异常转换为 IOError");
                Check(!plan->IsArmed(), "case9 MANIFEST 异常注入已命中");
                std::string got;
                Check(db.Get(Key(0), &got).ok() && got == Val(0),
                    "case9 提交失败后活动 MemTable 数据仍可读");
                Check(!db.Put(Key(1), Val(1)).ok(),
                    "case9 MANIFEST 状态不确定后拒绝后续写入");
            }
        }
        {
            lsm::DB db(opt);
            std::string got;
            const lsm::Status st = db.Get(Key(0), &got);
            Check(st.ok() && got == Val(0), "case9 重开后从 WAL 恢复完整数据");
            Check(db.Get(Key(1), &got).IsNotFound(),
                "case9 被拒绝的新写未进入恢复结果");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case10: RCU 安装阶段确定性抛 bad_alloc。Flush 的第一次 Install 是
    // RotateMemtable 的预发布（允许成功），第二次发生在 MANIFEST 已提交、
    // immutable 已退队之后。旧 SuperVersion 必须继续可读，DB 必须 fail-closed，
    // 重开后必须从已提交 SST 恢复完整数据。
    // ------------------------------------------------------------------------
    void TestSuperVersionInstallFailureAfterDurableFlushCommit() {
        struct FlushMode {
            const char* name;
            int builders;  // 1=serial, >1=parallel submit, <0=adaptive submit
        };
        const FlushMode modes[] = {
            { "serial", 1 },
            { "parallel", 2 },
            { "adaptive", -1 }
        };

        for (const auto& mode : modes) {
            const fs::path dir = Root() /
                (std::string("superversion_install_failure_") + mode.name);
            fs::remove_all(dir);
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_entries = 100000;
            opt.memtable_bytes = 64ull * 1024 * 1024;
            opt.immutable_stop_threshold = 8;
            opt.bg_interval_ms = 60000;  // 防止后台线程抢先消费测试中的安装故障点
            opt.file_number_reservation_size = 64;
            opt.parallel_flush_builders = mode.builders;
            {
                lsm::DB db(opt);
                Check(db.Put(Key(0), Val(0)).ok(),
                    std::string("case10/") + mode.name + " 建立 active MemTable 数据");

                // Flush: first Install stages the future mutable+immutable view
                // during rotation; second Install is after the durable SST/MANIFEST
                // commit in each of the serial, parallel and adaptive paths.
                lsm::VersionManager::FailInstallAfterForTesting(1);
                const lsm::Status flush = db.Flush();
                const bool failpoint_consumed =
                    !lsm::VersionManager::InstallFailurePendingForTesting();
                lsm::VersionManager::DisableInstallFailureForTesting();
                Check(!flush.ok(),
                    std::string("case10/") + mode.name +
                    " durable flush 后 SuperVersion 安装失败被报告");
                Check(failpoint_consumed,
                    std::string("case10/") + mode.name +
                    " 精确命中第二次 SuperVersion Install");

                std::string got;
                Check(db.Get(Key(0), &got).ok() && got == Val(0),
                    std::string("case10/") + mode.name +
                    " 发布失败后旧 SuperVersion 仍完整可读");
                Check(!db.Put(Key(1), Val(1)).ok(),
                    std::string("case10/") + mode.name +
                    " 发布失败后拒绝后续写入");
            }
            {
                lsm::DB db(opt);
                std::string got;
                const lsm::Status st = db.Get(Key(0), &got);
                Check(st.ok() && got == Val(0),
                    std::string("case10/") + mode.name +
                    " 重开后从已提交 SST 恢复完整数据");
                Check(db.Get(Key(1), &got).IsNotFound(),
                    std::string("case10/") + mode.name +
                    " 被拒绝的新写没有进入恢复结果");
            }
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case11: hazard slot / TLS-node 注册分配失败。GetReadView 必须回退到
    // mutex-protected Ref 慢路径，不得把 bad_alloc 传播给 DB::Get，也不能
    // 留下悬空 hazard 或泄漏半注册 slot；下一次读取应能正常注册快路径 slot。
    // ------------------------------------------------------------------------
    void TestSuperVersionHazardSlotAllocationFailureFallsBack() {
        const fs::path dir = Root() / "superversion_slot_allocation_failure";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_entries = 100000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            Check(db.Put(Key(0), Val(0)).ok(), "case11 建立可读数据");
            lsm::VersionManager::FailNextSlotRegistrationForTesting();
            std::string got;
            const lsm::Status first = db.Get(Key(0), &got);
            const bool failpoint_consumed =
                !lsm::VersionManager::SlotRegistrationFailurePendingForTesting();
            Check(failpoint_consumed, "case11 hazard slot 分配故障已命中");
            Check(first.ok() && got == Val(0),
                "case11 slot 注册失败后 Get 回退慢路径仍可读");
            got.clear();
            const lsm::Status second = db.Get(Key(0), &got);
            Check(second.ok() && got == Val(0),
                "case11 后续 Get 可正常注册 hazard slot 快路径");
        }
        {
            lsm::DB reopened(opt);
            std::string got;
            Check(reopened.Get(Key(0), &got).ok() && got == Val(0),
                "case11 slot 注册失败不影响重开数据完整性");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case12: 候选 Version 的复制/扩容/布局刷新发生在 MANIFEST Append 前。
    // 注入 bad_alloc 后，旧 Version 与 MANIFEST 必须保持不变，失败 SST 可以
    // 清理，immutable 队列保留并可重试；之后新写入及重开数据均完整。
    // ------------------------------------------------------------------------
    void TestVersionCandidatePreparationFailureIsRetryable() {
        const fs::path dir = Root() / "version_candidate_prepare_failure";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.file_number_reservation_size = 64;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;
        opt.bg_interval_ms = 60000;
        opt.parallel_flush_builders = 1;
        {
            lsm::DB db(opt);
            Check(db.Put(Key(0), Val(0)).ok(), "case12 seed 写入成功");
            // First flush consumes the initial file-number reservation. The
            // injected failure below will therefore hit the SST VersionEdit,
            // not the lazy file-number reservation edit.
            Check(db.Flush().ok(), "case12 seed Flush 建立文件号预留");

            Check(db.Put(Key(1), Val(1)).ok(), "case12 目标 immutable 写入成功");
            lsm::VersionSet::FailNextCandidatePreparationForTesting();
            const lsm::Status failed_flush = db.Flush();
            const bool failpoint_consumed =
                !lsm::VersionSet::CandidatePreparationFailurePendingForTesting();
            lsm::VersionSet::DisableCandidatePreparationFailureForTesting();
            Check(failpoint_consumed, "case12 候选 Version bad_alloc 故障已命中");
            Check(!failed_flush.ok(),
                "case12 预提交候选 Version 分配失败返回 IOError");

            std::string got;
            Check(db.Get(Key(1), &got).ok() && got == Val(1),
                "case12 预提交失败时 immutable 仍从旧读视图可见");
            Check(db.Put(Key(2), Val(2)).ok(),
                "case12 预提交失败不冻结后续写入");
            Check(db.Flush().ok(),
                "case12 保留的 immutable 与后续写入可重试 Flush");
            Check(db.Get(Key(0), &got).ok() && got == Val(0),
                "case12 原 SST 数据不受影响");
            Check(db.Get(Key(1), &got).ok() && got == Val(1),
                "case12 重试后目标数据可读");
            Check(db.Get(Key(2), &got).ok() && got == Val(2),
                "case12 重试期间后续数据可读");
        }
        {
            lsm::DB reopened(opt);
            std::string got;
            Check(reopened.Get(Key(0), &got).ok() && got == Val(0),
                "case12 seed 重开后完整");
            Check(reopened.Get(Key(1), &got).ok() && got == Val(1),
                "case12 失败后重试数据重开后完整");
            Check(reopened.Get(Key(2), &got).ok() && got == Val(2),
                "case12 后续写入重开后完整");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case13: 快照 CURRENT Rename 已执行，随后 SyncDir 抛出异常。LogAndApply
    // 必须返回 IOError 并将提交状态标为不确定；flush 不得弹出 immutable、
    // 删除 WAL 或继续接收写入。重开从新 CURRENT 指向的完整快照恢复数据。
    // ------------------------------------------------------------------------
    void TestSnapshotDirectorySyncExceptionRequiresReopen() {
        const fs::path dir = Root() / "snapshot_syncdir_exception";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.manifest_compaction_records = 6;
        opt.manifest_compaction_bytes = 0;
        opt.file_number_reservation_size = 64;
        opt.write_buffer_bytes = 0;
        opt.memtable_entries = 100000;
        opt.bg_interval_ms = 60000;
        {
            auto plan = std::make_shared<test::FaultPlan>();
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);
            {
                lsm::DB db(opt);
                // Flush path SyncDir calls: new WAL, SST, new MANIFEST, then
                // CURRENT after its Rename. Throw only at that final boundary.
                plan->ArmAfter(test::FaultPoint::kSyncDir, dir.generic_string(), 3,
                    test::FaultAction::kThrowException);
                Check(db.Put(Key(0), Val(0)).ok(), "case13 写入成功");
                const lsm::Status flush = db.Flush();
                const bool failpoint_consumed = !plan->IsArmed();
                Check(failpoint_consumed, "case13 CURRENT Rename 后 SyncDir 异常已命中");
                Check(!flush.ok(), "case13 不确定的快照切换异常返回 IOError");
                std::string got;
                Check(db.Get(Key(0), &got).ok() && got == Val(0),
                    "case13 发布失败前的旧读视图仍可读");
                Check(!db.Put(Key(1), Val(1)).ok(),
                    "case13 MANIFEST 状态不确定后拒绝新写");
            }
        }
        {
            lsm::DB reopened(opt);
            std::string got;
            Check(reopened.Get(Key(0), &got).ok() && got == Val(0),
                "case13 从 Rename 后的新 CURRENT 快照恢复完整数据");
            Check(reopened.Get(Key(1), &got).IsNotFound(),
                "case13 被拒绝的新写未进入恢复结果");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case14: MANIFEST Append 已真实完成完整记录后再抛异常（尚未 Sync）。
    // 数据库必须把提交视为不确定：保留 SST/WAL，不弹 immutable，不再接收写。
    // 重开走 truncate-tail，完整记录存在时从 SST 恢复；记录未持久化时从 WAL 恢复。
    // ------------------------------------------------------------------------
    void TestManifestAppendAfterWriteExceptionRequiresReopen() {
        const fs::path dir = Root() / "manifest_append_after_exception";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.write_buffer_bytes = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;
        opt.bg_interval_ms = 60000;
        opt.file_number_reservation_size = 64;
        {
            auto plan = std::make_shared<test::FaultPlan>();
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);
            {
                // Install the wrapper before DB construction because VersionSet
                // keeps its MANIFEST WritableFile handle for the DB lifetime.
                lsm::DB db(opt);
                Check(db.Put(Key(0), Val(0)).ok(), "case14 seed 写入成功");
                Check(db.Flush().ok(), "case14 seed Flush 预留后续文件号");

                Check(db.Put(Key(1), Val(1)).ok(), "case14 目标写入成功");
                plan->ArmAfter(test::FaultPoint::kAppend, "MANIFEST-", 1,
                    test::FaultAction::kThrowExceptionAfter);
                const lsm::Status flush = db.Flush();
                Check(!flush.ok(), "case14 MANIFEST Append 写入后抛异常返回 IOError");
                Check(!plan->IsArmed(), "case14 Append 后异常注入已命中");

                std::string got;
                Check(db.Get(Key(1), &got).ok() && got == Val(1),
                    "case14 不确定提交后旧 SuperVersion 仍保留目标数据");
                Check(!db.Put(Key(2), Val(2)).ok(),
                    "case14 MANIFEST Append 结果不确定后拒绝新写");
            }
        }
        {
            opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kTruncateTail;
            lsm::DB reopened(opt);
            std::string got;
            Check(reopened.Get(Key(0), &got).ok() && got == Val(0),
                "case14 seed 数据重开后完整");
            const lsm::Status target = reopened.Get(Key(1), &got);
            Check(target.ok() && got == Val(1),
                "case14 Append 异常后的目标记录从 SST 或保留的 WAL 完整恢复");
            Check(reopened.Get(Key(2), &got).IsNotFound(),
                "case14 被拒绝的新写未进入恢复结果");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case15: PurgeObsolete 在准备回收/保留列表时分配失败。待回收队列必须
    // 完整保留，仍被读者引用的旧 SuperVersion 不能释放；下次 Purge 应成功回收。
    // ------------------------------------------------------------------------
    void TestRcuPurgePreparationFailureRetainsViews() {
        lsm::VersionManager manager;
        lsm::SuperVersion* pinned = manager.GetReadView();
        manager.Install(new lsm::SuperVersion());
        Check(manager.PendingFreeCountForTesting() == 1,
            "case15 替换视图后旧视图进入待回收队列");

        lsm::VersionManager::FailNextPurgePreparationForTesting();
        manager.PurgeObsolete();
        Check(manager.PendingFreeCountForTesting() == 1,
            "case15 Purge 准备分配失败时旧指针仍留在队列");
        Check(pinned->RefCount() == 1,
            "case15 分配失败没有破坏仍被读者引用的旧视图");

        pinned->Unref();
        manager.PurgeObsolete();
        Check(manager.PendingFreeCountForTesting() == 0,
            "case15 故障消耗后再次 Purge 成功回收旧视图");

        lsm::SuperVersion* current = manager.GetReadView();
        Check(current != nullptr,
            "case15 回收失败与重试期间当前读视图始终可获取");
        current->Unref();
    }

    // ------------------------------------------------------------------------
    // case16: Layer numbers are encoded as u32 in MANIFEST but represented as
    // signed int in memory. Reject negative (UINT32_MAX on disk) and configured
    // out-of-range levels before any Version vector indexing or huge resize.
    // ------------------------------------------------------------------------
    void TestInvalidManifestLevelsRejected() {
        struct InvalidLevelCase {
            const char* name;
            bool deletion;
            int level;
        };
        const InvalidLevelCase cases[] = {
            { "negative-add", false, -1 },
            { "negative-delete", true, -1 },
            { "past-configured-depth", false, 7 }
        };
        for (const auto& test_case : cases) {
            const fs::path dir = Root() /
                (std::string("invalid_manifest_level_") + test_case.name);
            fs::remove_all(dir);
            MakeFlushedDb(dir, 1);

            uint64_t file_number = 0;
            fs::path sst_path;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() != ".sst") continue;
                try {
                    file_number = std::stoull(entry.path().stem().string());
                    sst_path = entry.path();
                    break;
                }
                catch (...) {}
            }
            Check(file_number != 0 && !sst_path.empty(),
                std::string("case16/") + test_case.name + " 找到有效 SST");
            if (file_number == 0 || sst_path.empty()) {
                fs::remove_all(dir);
                continue;
            }

            lsm::VersionEdit invalid;
            if (test_case.deletion) {
                invalid.DeleteFile(test_case.level, file_number);
            }
            else {
                invalid.AddFile(test_case.level, file_number, "", "",
                    fs::file_size(sst_path));
            }
            const fs::path manifest = ManifestPath(dir);
            const std::string before = ReadBytes(manifest);
            AppendBytes(manifest, EncodeRecord(invalid));
            const std::string corrupted = ReadBytes(manifest);

            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
                std::string("case16/") + test_case.name +
                " 非法层号拒绝恢复");
            Check(ReadBytes(manifest) == corrupted && corrupted.size() > before.size(),
                std::string("case16/") + test_case.name +
                " 严格恢复失败不修改 MANIFEST 原始字节");
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case17: A CRC-valid MANIFEST record may still contain a hostile length
    // prefix. The decoder must compare remaining byte counts before any pointer
    // arithmetic or string assignment, then reject the record as corruption.
    // ------------------------------------------------------------------------
    void TestOversizedManifestStringLengthRejected() {
        const fs::path dir = Root() / "oversized_manifest_string_length";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 1);

        uint64_t file_number = 0;
        fs::path sst_path;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.path().extension() != ".sst") continue;
            try {
                file_number = std::stoull(entry.path().stem().string());
                sst_path = entry.path();
                break;
            }
            catch (...) {}
        }
        Check(file_number != 0 && !sst_path.empty(),
            "case17 找到有效 SST");
        if (file_number == 0 || sst_path.empty()) {
            fs::remove_all(dir);
            return;
        }

        // MANIFEST v2 payload: version=2, tag4 AddFile(count=1), level=0,
        // file_number, file_size, then a smallest_ikey length of UINT32_MAX
        // but no corresponding bytes. CRC is computed over the complete payload,
        // ensuring this specifically exercises the structural length validator.
        std::string payload(1, static_cast<char>(2));
        PutU32LE(&payload, 4);  // AddedFiles
        PutU32LE(&payload, 1);  // one file
        PutU32LE(&payload, 0);  // level zero
        const uint64_t file_size = fs::file_size(sst_path);
        auto put_u64 = [&payload](uint64_t value) {
            for (unsigned shift = 0; shift < 64; shift += 8)
                payload.push_back(static_cast<char>((value >> shift) & 0xff));
        };
        put_u64(file_number);
        put_u64(file_size);
        PutU32LE(&payload, (std::numeric_limits<uint32_t>::max)());

        std::string record;
        PutU32LE(&record,
            static_cast<uint32_t>(payload.size()) | kManifestFlag);
        PutU32LE(&record, lsm::CRC32C::Compute(payload.data(), payload.size()));
        record.append(payload);

        const fs::path manifest = ManifestPath(dir);
        const std::string before = ReadBytes(manifest);
        AppendBytes(manifest, record);
        const std::string corrupted = ReadBytes(manifest);
        Check(corrupted.size() == before.size() + record.size(),
            "case17 malformed record is fully appended with a valid CRC");

        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case17 oversized string length is rejected as MANIFEST corruption");
        Check(ReadBytes(manifest) == corrupted,
            "case17 strict recovery preserves original MANIFEST bytes");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case18: LastSequence is persisted in 64 bits, but SST internal keys only
    // encode 56 bits and reserve the all-ones value as the read probe sentinel.
    // A CRC-valid MANIFEST must not advance the DB beyond the assignable domain.
    // ------------------------------------------------------------------------
    void TestManifestLastSequenceOutsideInternalKeyDomainRejected() {
        const fs::path dir = Root() / "manifest_last_sequence_out_of_domain";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 1);

        lsm::VersionEdit invalid;
        invalid.SetLastSequence(lsm::kMaxSequenceNumber);
        const fs::path manifest = ManifestPath(dir);
        const std::string before = ReadBytes(manifest);
        AppendBytes(manifest, EncodeRecord(invalid));
        const std::string corrupted = ReadBytes(manifest);

        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case18 MANIFEST reserved 56-bit sentinel LastSequence is rejected");
        Check(ReadBytes(manifest) == corrupted,
            "case18 rejected LastSequence does not rewrite MANIFEST bytes");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case19: file_size and file_number in MANIFEST are recovery/compaction
    // metadata. A CRC-valid edit must not be allowed to lie about the physical
    // SST identity or size; opening must fail before publishing the Version.
    // ------------------------------------------------------------------------
    void TestManifestSstIdentityAndSizeMustMatch() {
        const fs::path dir = Root() / "manifest_sst_identity_size_mismatch";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 1);

        uint64_t file_number = 0;
        uint64_t actual_size = 0;
        fs::path sst_path;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.path().extension() != ".sst") continue;
            try {
                file_number = std::stoull(entry.path().stem().string());
                sst_path = entry.path();
                actual_size = fs::file_size(sst_path);
                break;
            }
            catch (...) {}
        }
        Check(file_number != 0 && !sst_path.empty() && actual_size > 0,
            "case19 找到有效 SST 与实际长度");
        if (file_number == 0 || sst_path.empty() || actual_size == 0) {
            fs::remove_all(dir);
            return;
        }

        const std::string boundary = lsm::MakeInternalKey(
            Key(0), 1, lsm::ValueType::kValue);
        lsm::VersionEdit invalid;
        invalid.AddFile(0, file_number, boundary, boundary, actual_size + 1);
        const fs::path manifest = ManifestPath(dir);
        const std::string before = ReadBytes(manifest);
        AppendBytes(manifest, EncodeRecord(invalid));
        const std::string corrupted = ReadBytes(manifest);

        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case19 MANIFEST SST file_size mismatch is rejected");
        Check(ReadBytes(manifest) == corrupted && corrupted.size() > before.size(),
            "case19 rejecting mismatched SST metadata preserves MANIFEST bytes");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case29: A CRC-valid MANIFEST range narrower than the actual SST must be
    // rejected. Wider bounds are conservative and remain backward-compatible.
    // ------------------------------------------------------------------------
    void TestManifestSstRangeMustCoverActualKeys() {
        const fs::path dir = Root() / "manifest_sst_range_mismatch";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 5);

        uint64_t file_number = 0;
        uint64_t file_size = 0;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.path().extension() != ".sst") continue;
            file_number = std::stoull(entry.path().stem().string());
            file_size = fs::file_size(entry.path());
            break;
        }
        Check(file_number != 0 && file_size != 0,
            "case29 locate live SST for key-range validation");
        if (file_number == 0 || file_size == 0) {
            fs::remove_all(dir);
            return;
        }

        const std::string narrow_smallest = lsm::MakeInternalKey(
            Key(1), lsm::kMaxAssignableSequenceNumber, lsm::ValueType::kValue);
        const std::string narrow_largest = lsm::MakeInternalKey(
            Key(3), 0, lsm::ValueType::kDeletion);
        lsm::VersionEdit replace;
        replace.DeleteFile(0, file_number);
        replace.AddFile(0, file_number, narrow_smallest, narrow_largest, file_size);
        const fs::path manifest = ManifestPath(dir);
        const std::string before = ReadBytes(manifest);
        const std::string record = EncodeRecord(replace);
        AppendBytes(manifest, record);
        const std::string after = ReadBytes(manifest);
        Check(after.size() == before.size() + record.size(),
            "case29 CRC-valid replacement metadata appended");

        bool rejected_for_range = false;
        try {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::DB db(opt);
        }
        catch (const std::exception& e) {
            const std::string message = e.what();
            rejected_for_range =
                message.find("MANIFEST SST smallest key excludes") != std::string::npos ||
                message.find("MANIFEST SST largest key excludes") != std::string::npos;
        }
        Check(rejected_for_range,
            "case29 recovery rejects CRC-valid MANIFEST range that hides real SST keys");
        Check(ReadBytes(manifest) == after,
            "case29 rejecting false range metadata leaves MANIFEST unchanged");
        Check(fs::exists(dir / (std::to_string(file_number) + ".sst")),
            "case29 rejecting false range metadata preserves the SST");
        fs::remove_all(dir);

        // A wider bound cannot hide data; it is conservative and remains valid.
        const fs::path wide_dir = Root() / "manifest_sst_range_wide";
        fs::remove_all(wide_dir);
        MakeFlushedDb(wide_dir, 5);
        file_number = 0;
        file_size = 0;
        for (const auto& entry : fs::directory_iterator(wide_dir)) {
            if (entry.path().extension() != ".sst") continue;
            file_number = std::stoull(entry.path().stem().string());
            file_size = fs::file_size(entry.path());
            break;
        }
        if (file_number != 0 && file_size != 0) {
            lsm::VersionEdit wide;
            wide.DeleteFile(0, file_number);
            wide.AddFile(0, file_number,
                lsm::MakeInternalKey(Key(0), lsm::kMaxAssignableSequenceNumber,
                    lsm::ValueType::kValue),
                lsm::MakeInternalKey(Key(99), 0, lsm::ValueType::kDeletion),
                file_size);
            AppendBytes(ManifestPath(wide_dir), EncodeRecord(wide));
            Check(TryOpen(wide_dir, lsm::ManifestRecoveryMode::kStrict),
                "case29 wider MANIFEST range remains backward-compatible");
        } else {
            Check(false, "case29 wider-range fixture has a live SST");
        }
        fs::remove_all(wide_dir);
    }

    // ------------------------------------------------------------------------
    // case30: ValidateKeyRange is enforced before every live Version publication,
    // not only on restart. A wrong range must never reach point-read selection.
    // ------------------------------------------------------------------------
    void TestRuntimeVersionCommitRejectsNarrowSstRange() {
        const fs::path dir = Root() / "runtime_sst_range_mismatch";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 5);

        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
        const lsm::Status recovered = versions.Recover();
        Check(recovered.ok(), "case30 recover VersionSet fixture");
        if (!recovered.ok()) {
            fs::remove_all(dir);
            return;
        }

        const auto current = versions.Current();
        int target_level = -1;
        lsm::Version::FileMeta target{};
        bool found = false;
        for (size_t level = 0; level < current->levels.size() && !found; ++level) {
            if (!current->levels[level].empty()) {
                target_level = static_cast<int>(level);
                target = current->levels[level].front();
                found = true;
            }
        }
        Check(found, "case30 locate a live SST to re-register");
        if (!found) {
            fs::remove_all(dir);
            return;
        }

        lsm::VersionEdit edit;
        edit.DeleteFile(target_level, target.number);
        edit.AddFile(target_level, target.number,
            lsm::MakeInternalKey(Key(1), lsm::kMaxAssignableSequenceNumber,
                lsm::ValueType::kValue),
            lsm::MakeInternalKey(Key(3), 0, lsm::ValueType::kDeletion),
            target.file_size, target.last_sequence);

        const std::string manifest_before = ReadBytes(ManifestPath(dir));
        const lsm::Status status = versions.LogAndApply(&edit, { target.reader });
        Check(status.IsCorruption(),
            "case30 runtime LogAndApply rejects SST range that hides actual keys");
        Check(versions.Current()->levels[target_level].size() ==
                current->levels[target_level].size(),
            "case30 rejected range leaves current Version unchanged");
        Check(ReadBytes(ManifestPath(dir)) == manifest_before,
            "case30 rejected range is not appended to MANIFEST");

        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case31: MANIFEST boundaries must themselves be valid ordered internal keys.
    // ------------------------------------------------------------------------
    void TestManifestInternalKeyBoundariesValidated() {
        // A legal user-key interval with an invalid type byte must not enter Version.
        {
            const fs::path dir = Root() / "manifest_invalid_boundary_type";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            uint64_t number = 0, size = 0;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() != ".sst") continue;
                number = std::stoull(entry.path().stem().string());
                size = fs::file_size(entry.path());
                break;
            }
            Check(number != 0 && size != 0, "case31 locate SST for invalid-tag fixture");
            if (number != 0 && size != 0) {
                lsm::VersionEdit invalid;
                invalid.DeleteFile(0, number);
                invalid.AddFile(0, number,
                    lsm::MakeInternalKey(Key(0), 1, lsm::ValueType::kMaxValueType),
                    lsm::MakeInternalKey(Key(99), 0, lsm::ValueType::kDeletion), size);
                AppendBytes(ManifestPath(dir), EncodeRecord(invalid));
                bool rejected = false;
                try {
                    lsm::Options opt;
                    opt.db_path = dir.generic_string();
                    lsm::DB db(opt);
                } catch (const std::exception& e) {
                    rejected = std::string(e.what()).find(
                        "invalid internal-key boundary") != std::string::npos;
                }
                Check(rejected,
                    "case31 invalid MANIFEST boundary ValueType is rejected as corruption");
            }
            fs::remove_all(dir);
        }

        // For one user key, seq=0 sorts after the maximum sequence sentinel.
        // Those endpoint tags are individually permitted for conservative bounds,
        // but using them in reverse order is not a valid [smallest, largest] pair.
        {
            const fs::path dir = Root() / "manifest_reversed_internal_bounds";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 1);
            uint64_t number = 0, size = 0;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() != ".sst") continue;
                number = std::stoull(entry.path().stem().string());
                size = fs::file_size(entry.path());
                break;
            }
            Check(number != 0 && size != 0, "case31 locate single-key SST");
            if (number != 0 && size != 0) {
                lsm::VersionEdit invalid;
                invalid.DeleteFile(0, number);
                invalid.AddFile(0, number,
                    lsm::MakeInternalKey(Key(0), 0, lsm::ValueType::kDeletion),
                    lsm::MakeInternalKey(Key(0), lsm::kMaxSequenceNumber,
                        lsm::ValueType::kValue), size);
                AppendBytes(ManifestPath(dir), EncodeRecord(invalid));
                bool rejected = false;
                try {
                    lsm::Options opt;
                    opt.db_path = dir.generic_string();
                    lsm::DB db(opt);
                } catch (const std::exception& e) {
                    rejected = std::string(e.what()).find(
                        "smallest internal key exceeds largest") != std::string::npos;
                }
                Check(rejected,
                    "case31 reversed same-user internal-key bounds are rejected");
            }
            fs::remove_all(dir);
        }

        // A structurally readable, zero-entry SST must never become a live Version
        // file: it cannot contribute any point or metadata key to candidate lookup.
        {
            const fs::path dir = Root() / "manifest_empty_sst";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 1);
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            uint64_t number = 1000000;
            while (fs::exists(dir / (std::to_string(number) + ".sst"))) ++number;
            const fs::path empty_path = dir / (std::to_string(number) + ".sst");
            uint64_t size = 0;
            {
                lsm::TableBuilder builder(empty_path.generic_string(), opt);
                const lsm::Status finish = builder.Finish();
                Check(finish.ok(), "case31 create structurally valid empty SST");
                size = builder.ApproxSize();
            }
            Check(size != 0, "case31 empty SST has a valid footer and physical size");
            if (size != 0) {
                lsm::VersionEdit invalid;
                invalid.AddFile(0, number,
                    lsm::MakeInternalKey(Key(0), lsm::kMaxAssignableSequenceNumber,
                        lsm::ValueType::kValue),
                    lsm::MakeInternalKey(Key(99), 0, lsm::ValueType::kDeletion), size);
                AppendBytes(ManifestPath(dir), EncodeRecord(invalid));
                bool rejected = false;
                try {
                    lsm::DB db(opt);
                } catch (const std::exception& e) {
                    rejected = std::string(e.what()).find(
                        "empty SST with no data or metadata keys") != std::string::npos;
                }
                Check(rejected, "case31 empty SST cannot be registered as live");
            }
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case32: Empty user keys, single-entry SSTs and metadata-only SSTs are
    // legitimate and their conservative internal-key bounds must still open.
    // ------------------------------------------------------------------------
    void TestManifestRangeValidEdgeCases() {
        const fs::path dir = Root() / "manifest_range_valid_edge_cases";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        {
            lsm::DB db(opt);
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            Check(db.Put("", "empty-user-key-value").ok(),
                "case32 write an empty user key");
            Check(db.Flush().ok(),
                "case32 flush a single-entry SST whose user key is empty");
            Check(db.Merge("meta-only-empty-data", "operand").ok(),
                "case32 create a merge-only key without point data");
            Check(db.Flush().ok(),
                "case32 flush a metadata-only SST");
        }
        Check(TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case32 empty-key and meta-only SST bounds pass strict recovery");
        {
            lsm::DB reopened(opt);
            reopened.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            std::string value;
            const auto empty_status = reopened.Get("", &value);
            Check(empty_status.ok() && value == "empty-user-key-value",
                "case32 empty user key remains readable after reopen");
            const auto meta_status = reopened.Get("meta-only-empty-data", &value);
            Check(meta_status.ok() && value == "operand",
                "case32 metadata-only SST remains readable after reopen");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // cases20/21: MANIFEST is an ordered commit log. The durable sequence and
    // minimum WAL generation are monotone high-water marks; a later CRC-valid
    // record must not move either one backwards.
    // ------------------------------------------------------------------------
    void TestManifestHighWaterMarksCannotRegress() {
        struct Regression {
            const char* name;
            bool sequence;
        };
        const Regression cases[] = {
            { "last-sequence", true },
            { "log-number", false }
        };
        for (const auto& regression : cases) {
            const fs::path dir = Root() /
                (std::string("manifest_regression_") + regression.name);
            fs::remove_all(dir);
            MakeFlushedDb(dir, 1);

            lsm::VersionEdit invalid;
            if (regression.sequence)
                invalid.SetLastSequence(0);
            else
                invalid.SetLogNumber(0);

            const fs::path manifest = ManifestPath(dir);
            const std::string before = ReadBytes(manifest);
            const std::string record = EncodeRecord(invalid);
            AppendBytes(manifest, record);
            const std::string after = ReadBytes(manifest);

            Check(after.size() == before.size() + record.size() &&
                  after.compare(before.size(), record.size(), record) == 0,
                std::string("case20/21 ") + regression.name +
                " CRC-valid regressing edit appended");
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
                std::string("case20/21 ") + regression.name +
                " regression is rejected during recovery");
            Check(ReadBytes(manifest) == after,
                std::string("case20/21 ") + regression.name +
                " rejected recovery preserves original MANIFEST bytes");
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case22: Compaction has durably replaced its input SSTs before the coalesced
    // SuperVersion publication. If RCU Install fails, the old pinned read view
    // must still read its open input readers, new mutations must fail closed,
    // and reopening must use the committed output SSTs.
    // ------------------------------------------------------------------------
    void TestCompactionSuperVersionInstallFailureKeepsOldReadersUsable() {
        const fs::path dir = Root() / "compaction_superversion_install_failure";
        fs::remove_all(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.write_buffer_bytes = 0;
        opt.memtable_entries = 100000;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.immutable_stop_threshold = 8;
        opt.level0_trigger = 2;
        opt.bg_interval_ms = 60000;
        opt.file_number_reservation_size = 64;

        {
            lsm::DB db(opt);
            Check(db.Put(Key(0), Val(0)).ok(), "case22 第一个 L0 写入成功");
            Check(db.Flush().ok(), "case22 第一个 L0 SST 已提交");
            Check(db.Put(Key(0), Val(1)).ok(), "case22 第二个 L0 写入成功");
            Check(db.Flush().ok(), "case22 第二个 L0 SST 已提交");

            lsm::VersionManager::FailNextInstallForTesting();
            const lsm::Status compact = db.Compact();
            const bool consumed =
                !lsm::VersionManager::InstallFailurePendingForTesting();
            lsm::VersionManager::DisableInstallFailureForTesting();
            Check(!compact.ok(), "case22 compaction 后 SuperVersion 发布失败应返回错误");
            Check(consumed, "case22 确实完成了 compaction 并命中读视图安装故障");

            std::string got;
            Check(db.Get(Key(0), &got).ok() && got == Val(1),
                "case22 发布失败后旧 SuperVersion 仍能读取最新旧 SST");
            Check(!db.Put(Key(1), Val(2)).ok(),
                "case22 发布失败后拒绝新写");
        }
        {
            lsm::DB reopened(opt);
            std::string got;
            Check(reopened.Get(Key(0), &got).ok() && got == Val(1),
                "case22 重开后从 compaction 输出 SST 恢复最新值");
            Check(reopened.Get(Key(1), &got).IsNotFound(),
                "case22 被拒绝的新写未进入恢复结果");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case23: Runtime deletion is keyed by (level, file_number). Recovery must
    // enforce the same identity instead of erasing by file_number alone.
    // ------------------------------------------------------------------------
    void TestManifestDeleteLevelMustMatchLiveSst() {
        const fs::path dir = Root() / "delete_level_mismatch";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 5);

        fs::path sst_path;
        uint64_t file_number = 0;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.path().extension() != ".sst") continue;
            sst_path = entry.path();
            file_number = std::stoull(sst_path.stem().string());
            break;
        }
        Check(file_number != 0 && !sst_path.empty(),
            "case23 locate the live L0 SST");

        const fs::path manifest = ManifestPath(dir);
        const std::string original_manifest = ReadBytes(manifest);
        lsm::VersionEdit wrong_delete;
        wrong_delete.DeleteFile(1, file_number);  // Actual file is in L0.
        AppendBytes(manifest, EncodeRecord(wrong_delete));

        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case23 recovery rejects DeleteFile with a mismatched level");
        Check(fs::exists(sst_path),
            "case23 rejecting the malformed edit leaves the SST file untouched");

        // Restore the valid MANIFEST bytes and prove the underlying data remains
        // readable; the failed open must not have changed the live database files.
        {
            std::ofstream out(manifest, std::ios::binary | std::ios::trunc);
            out.write(original_manifest.data(),
                static_cast<std::streamsize>(original_manifest.size()));
        }
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            lsm::DB db(opt);
            CheckKeys(db, 5, "case23 original SST data remains readable after restoring MANIFEST");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case24: Duplicate singleton fields and a version-only v2 payload are
    // malformed records even when their outer CRC is valid.
    // ------------------------------------------------------------------------
    void TestManifestRejectsDuplicateAndEmptyVersionedEdits() {
        const fs::path dir = Root() / "duplicate_manifest_tags";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 5);
        const fs::path manifest = ManifestPath(dir);
        const std::string original = ReadBytes(manifest);

        auto append_v2_payload = [&](const std::string& payload) {
            std::string record;
            PutU32LE(&record,
                static_cast<uint32_t>(payload.size()) | kManifestFlag);
            PutU32LE(&record, lsm::CRC32C::Compute(payload.data(), payload.size()));
            record.append(payload);
            AppendBytes(manifest, record);
        };

        // MakeFlushedDb(5) commits LastSequence=5. Repeating the same value
        // avoids triggering the separate monotonicity check on older decoders.
        std::string duplicate_payload(1, static_cast<char>(2));
        PutU32LE(&duplicate_payload, 1);
        for (unsigned shift = 0; shift < 64; shift += 8)
            duplicate_payload.push_back(static_cast<char>((5ull >> shift) & 0xFF));
        PutU32LE(&duplicate_payload, 1);
        for (unsigned shift = 0; shift < 64; shift += 8)
            duplicate_payload.push_back(static_cast<char>((5ull >> shift) & 0xFF));
        append_v2_payload(duplicate_payload);
        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case24 duplicate LastSequence tag is rejected despite valid CRC");

        {
            std::ofstream out(manifest, std::ios::binary | std::ios::trunc);
            out.write(original.data(), static_cast<std::streamsize>(original.size()));
        }
        append_v2_payload(std::string(1, static_cast<char>(2)));
        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case24 version-only v2 record with empty edit is rejected");

        {
            std::ofstream out(manifest, std::ios::binary | std::ios::trunc);
            out.write(original.data(), static_cast<std::streamsize>(original.size()));
        }
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            lsm::DB db(opt);
            CheckKeys(db, 5, "case24 restoring the original MANIFEST preserves all SST data");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case25: A duplicate delete or a duplicate live AddFile must not be folded
    // by file number into a different state than the runtime Version operations.
    // ------------------------------------------------------------------------
    void TestManifestRejectsDuplicateSstIdentityOperations() {
        {
            const fs::path dir = Root() / "duplicate_sst_delete";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            uint64_t file_number = 0;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() == ".sst") {
                    file_number = std::stoull(entry.path().stem().string());
                    break;
                }
            }
            lsm::VersionEdit duplicate_delete;
            duplicate_delete.DeleteFile(0, file_number);
            duplicate_delete.DeleteFile(0, file_number);
            AppendBytes(ManifestPath(dir), EncodeRecord(duplicate_delete));
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
                "case25 duplicate DeleteFile for one SST is rejected");
            fs::remove_all(dir);
        }
        {
            const fs::path dir = Root() / "duplicate_sst_add";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            uint64_t file_number = 0;
            uint64_t file_size = 0;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() == ".sst") {
                    file_number = std::stoull(entry.path().stem().string());
                    file_size = fs::file_size(entry.path());
                    break;
                }
            }
            lsm::VersionEdit duplicate_add;
            duplicate_add.AddFile(0, file_number, "", "", file_size);
            AppendBytes(ManifestPath(dir), EncodeRecord(duplicate_add));
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
                "case25 AddFile cannot re-add an already-live SST number");
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case26: SST file number zero is reserved. Recovery must enforce the same
    // invariant as runtime VersionEdit commit validation for both Add and Delete.
    // ------------------------------------------------------------------------
    void TestManifestRejectsSstFileNumberZero() {
        {
            const fs::path dir = Root() / "manifest_add_sst_zero";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);

            fs::path source;
            uint64_t size = 0;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() == ".sst") {
                    source = entry.path();
                    size = fs::file_size(source);
                    break;
                }
            }
            Check(!source.empty(), "case26 locate an existing SST fixture");
            if (!source.empty()) {
                fs::copy_file(source, dir / "0.sst",
                    fs::copy_options::overwrite_existing);
                lsm::VersionEdit invalid;
                invalid.AddFile(0, 0,
                    lsm::MakeInternalKey(Key(0), 1, lsm::ValueType::kValue),
                    lsm::MakeInternalKey(Key(4), 5, lsm::ValueType::kValue),
                    size);
                AppendBytes(ManifestPath(dir), EncodeRecord(invalid));
                Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
                    "case26 MANIFEST AddFile with SST number zero is rejected");
            }
            fs::remove_all(dir);
        }
        {
            const fs::path dir = Root() / "manifest_delete_sst_zero";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            lsm::VersionEdit invalid;
            invalid.DeleteFile(0, 0);
            AppendBytes(ManifestPath(dir), EncodeRecord(invalid));
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
                "case26 MANIFEST DeleteFile with SST number zero is rejected");
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case33: WAL lifecycle/high-water and durable-boundary tags are independently
    // round-tripped; malformed/truncated new tags must be rejected by VersionEdit.
    // ------------------------------------------------------------------------
    void TestWalManifestEditTagsRoundTripAndRejectMalformed() {
        lsm::VersionEdit edit;
        edit.SetLastSequence(91);
        edit.EnableWalTracking(42);
        edit.AddWalGeneration(lsm::VersionEdit::WalGenerationAction::kCreate, 700, 0);
        edit.AddWalGeneration(lsm::VersionEdit::WalGenerationAction::kPublishSegment, 700, 1);
        edit.AddWalGeneration(lsm::VersionEdit::WalGenerationAction::kPublishSegment, 700, 2);
        edit.AddWalDurableBoundary(700, 0, 128, 80);
        edit.AddWalDurableBoundary(700, 1, 256, 91);
        edit.AddWalGeneration(lsm::VersionEdit::WalGenerationAction::kObsolete, 700, 0);

        const std::string encoded = edit.Encode();
        lsm::VersionEdit decoded;
        Check(decoded.Decode(encoded.data(), encoded.size()),
            "case33 WAL lifecycle and durable-boundary tags decode");
        Check(decoded.WalGenerationEdits().size() == 4,
            "case33 all generation lifecycle events survive round-trip");
        Check(decoded.WalDurableBoundaries().size() == 2,
            "case33 all per-segment durable boundaries survive round-trip");
        Check(decoded.WalGenerationEdits().size() == 4 &&
            decoded.WalGenerationEdits()[0].action ==
                lsm::VersionEdit::WalGenerationAction::kCreate &&
            decoded.WalGenerationEdits()[2].segment == 2 &&
            decoded.WalGenerationEdits()[3].action ==
                lsm::VersionEdit::WalGenerationAction::kObsolete,
            "case33 generation event order and payloads are preserved");
        Check(decoded.WalDurableBoundaries().size() == 2 &&
            decoded.WalDurableBoundaries()[1].generation == 700 &&
            decoded.WalDurableBoundaries()[1].segment == 1 &&
            decoded.WalDurableBoundaries()[1].durable_size == 256 &&
            decoded.WalDurableBoundaries()[1].last_sequence == 91,
            "case33 durable boundary fields are preserved");
        Check(decoded.HasWalTrackingMarker() &&
            decoded.WalLegacyMaxGeneration() == 42,
            "case33 WAL tracking schema marker and legacy cutoff survive round-trip");
        Check(decoded.Encode() == encoded,
            "case33 WAL metadata encoding is canonical and stable");

        lsm::VersionEdit create_only;
        create_only.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kCreate, 701, 0);
        const std::string create_bytes = create_only.Encode();
        lsm::VersionEdit truncated;
        Check(!truncated.Decode(create_bytes.data(), create_bytes.size() - 1),
            "case33 truncated generation event is rejected");

        lsm::VersionEdit boundary_only;
        boundary_only.AddWalDurableBoundary(701, 0, 64, 1);
        const std::string boundary_bytes = boundary_only.Encode();
        Check(!truncated.Decode(boundary_bytes.data(), boundary_bytes.size() - 1),
            "case33 truncated durable boundary is rejected");

        std::string invalid_action = create_bytes;
        invalid_action[12] = static_cast<char>(0xff);
        Check(!truncated.Decode(invalid_action.data(), invalid_action.size()),
            "case33 unknown generation event action is rejected");

        std::string zero_generation = create_bytes;
        for (size_t i = 4; i < 12; ++i) zero_generation[i] = 0;
        Check(!truncated.Decode(zero_generation.data(), zero_generation.size()),
            "case33 zero WAL generation identity is rejected");

        std::string invalid_schema = std::string(4, '\0');
        invalid_schema[0] = 9;
        invalid_schema.append(std::string(4, '\0'));
        invalid_schema[4] = 3;
        Check(!truncated.Decode(invalid_schema.data(), invalid_schema.size()),
            "case33 unsupported WAL tracking schema version is rejected");

        std::string legacy_schema(4, '\0');
        for (char& byte : legacy_schema) byte = 0;
        legacy_schema[0] = 9;
        legacy_schema.append(4, '\0');
        legacy_schema[4] = 1;
        lsm::VersionEdit legacy_decoded;
        Check(legacy_decoded.Decode(legacy_schema.data(), legacy_schema.size()) &&
            legacy_decoded.HasWalTrackingMarker() &&
            legacy_decoded.WalLegacyMaxGeneration() == 0,
            "case33 earlier schema v1 remains readable with explicit zero cutoff");

        lsm::VersionEdit invalid_segment;
        invalid_segment.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kPublishSegment, 702, 0);
        const std::string invalid_segment_bytes = invalid_segment.Encode();
        Check(!truncated.Decode(invalid_segment_bytes.data(), invalid_segment_bytes.size()),
            "case33 segment publication cannot publish segment zero");
    }

    // ------------------------------------------------------------------------
    // case34: VersionSet applies WAL metadata as a monotonic state machine,
    // persists it through MANIFEST replay and full snapshot compaction.
    // ------------------------------------------------------------------------
    void TestWalMetadataStateMachineAndSnapshotRecovery() {
        const fs::path dir = Root() / "wal_manifest_state_machine";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.manifest_compaction_records = 3;
        opt.manifest_compaction_bytes = 0;

        uint64_t first_generation = 0;
        uint64_t next_generation = 0;
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(), "case34 initialize empty VersionSet");
            Check(!versions.WalTrackingEnabled(),
                "case34 old/empty MANIFEST begins without WAL tracking marker");
            Check(versions.NewFileNumber(&first_generation).ok(),
                "case34 reserve first WAL generation identity");

            lsm::VersionEdit create;
            create.EnableWalTracking(0);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, first_generation);
            Check(versions.LogAndApply(&create, {}).ok(),
                "case34 create first tracked WAL generation");

            lsm::VersionEdit publish;
            publish.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                first_generation, 1);
            Check(versions.LogAndApply(&publish, {}).ok(),
                "case34 publish contiguous segment one");

            lsm::VersionEdit boundary;
            boundary.AddWalDurableBoundary(first_generation, 1, 256, 17);
            Check(versions.LogAndApply(&boundary, {}).ok(),
                "case34 persist segment durable boundary");
            const auto state = versions.WalGenerations();
            const auto found = state.find(first_generation);
            Check(versions.WalTrackingEnabled() && found != state.end() &&
                found->second.highest_segment == 1 &&
                found->second.durable_segments.count(1) == 1 &&
                found->second.durable_segments.at(1).durable_size == 256 &&
                found->second.durable_segments.at(1).last_sequence == 17,
                "case34 runtime state contains published high-water and durable boundary");

            lsm::VersionEdit duplicate_boundary;
            duplicate_boundary.AddWalDurableBoundary(first_generation, 1, 256, 17);
            Check(versions.LogAndApply(&duplicate_boundary, {}).ok(),
                "case34 exact duplicate durable boundary is idempotent");
            const auto duplicate_state = versions.WalGenerations();
            const auto duplicate_generation = duplicate_state.find(first_generation);
            Check(duplicate_generation != duplicate_state.end() &&
                duplicate_generation->second.durable_segments.at(1).durable_size == 256 &&
                duplicate_generation->second.durable_segments.at(1).last_sequence == 17,
                "case34 duplicate boundary leaves the stable prefix unchanged");

            const std::string manifest_before = ReadBytes(ManifestPath(dir));
            lsm::VersionEdit regressed;
            regressed.AddWalDurableBoundary(first_generation, 1, 128, 16);
            Check(!versions.LogAndApply(&regressed, {}).ok(),
                "case34 regressed durable boundary is rejected before append");
            Check(ReadBytes(ManifestPath(dir)) == manifest_before,
                "case34 rejected boundary does not mutate MANIFEST bytes");

            lsm::VersionEdit zero_sequence;
            zero_sequence.AddWalDurableBoundary(first_generation, 1, 512, 0);
            Check(!versions.LogAndApply(&zero_sequence, {}).ok(),
                "case34 nonempty durable boundary with sequence zero is rejected");
            Check(ReadBytes(ManifestPath(dir)) == manifest_before,
                "case34 zero-sequence boundary does not mutate MANIFEST bytes");

            lsm::VersionEdit same_size_new_sequence;
            same_size_new_sequence.AddWalDurableBoundary(first_generation, 1, 256, 18);
            Check(!versions.LogAndApply(&same_size_new_sequence, {}).ok(),
                "case34 sequence cannot advance without a larger durable byte boundary");
            Check(ReadBytes(ManifestPath(dir)) == manifest_before,
                "case34 inconsistent same-size boundary does not mutate MANIFEST bytes");

            lsm::VersionEdit larger_size_same_sequence;
            larger_size_same_sequence.AddWalDurableBoundary(first_generation, 1, 512, 17);
            Check(!versions.LogAndApply(&larger_size_same_sequence, {}).ok(),
                "case34 durable byte boundary cannot advance without a larger last sequence");
            Check(ReadBytes(ManifestPath(dir)) == manifest_before,
                "case34 inconsistent same-sequence boundary does not mutate MANIFEST bytes");

            lsm::VersionEdit changed_cutoff;
            changed_cutoff.EnableWalTracking(1);
            Check(!versions.LogAndApply(&changed_cutoff, {}).ok(),
                "case34 legacy cutoff cannot change after tracking is enabled");

            lsm::VersionEdit gap;
            gap.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                first_generation, 3);
            Check(!versions.LogAndApply(&gap, {}).ok(),
                "case34 non-contiguous segment publication is rejected");
        }

        // Disable the threshold in this phase so the obsolete state can be
        // observed before a later explicit snapshot-compaction check.
        opt.manifest_compaction_records = 100000;
        {
            lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
            Check(reopened.Recover().ok(),
                "case34 reopen replays tracked WAL metadata");
            const auto state = reopened.WalGenerations();
            const auto found = state.find(first_generation);
            Check(reopened.WalTrackingEnabled() && found != state.end() &&
                found->second.highest_segment == 1 &&
                found->second.durable_segments.count(1) == 1 &&
                found->second.durable_segments.at(1).durable_size == 256 &&
                found->second.durable_segments.at(1).last_sequence == 17,
                "case34 snapshot compaction preserves WAL generation state");

            Check(reopened.NewFileNumber(&next_generation).ok() &&
                next_generation > first_generation,
                "case34 allocate a strictly newer WAL generation");
            lsm::VersionEdit rotate;
            rotate.SetLogNumber(next_generation);
            rotate.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, next_generation);
            rotate.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kObsolete, first_generation);
            Check(reopened.LogAndApply(&rotate, {}).ok(),
                "case34 replay floor advance and old generation obsoletion commit together");
            const auto rotated = reopened.WalGenerations();
            const auto old_generation = rotated.find(first_generation);
            const auto active_generation = rotated.find(next_generation);
            Check(old_generation != rotated.end(),
                "case34 obsolete generation remains in state until snapshot rewrite");
            Check(old_generation != rotated.end() && old_generation->second.obsolete,
                "case34 old generation is explicitly marked obsolete");
            Check(active_generation != rotated.end() && !active_generation->second.obsolete,
                "case34 new generation remains active");
        }
        {
            lsm::Options compact_opt = opt;
            compact_opt.manifest_compaction_records = 3;
            lsm::VersionSet compacted(dir.generic_string(), compact_opt, nullptr);
            Check(compacted.Recover().ok(),
                "case34 reopen before obsolete-state snapshot compaction");
            lsm::VersionEdit snapshot_trigger;
            snapshot_trigger.SetLastSequence(compacted.LastSequence());
            Check(compacted.LogAndApply(&snapshot_trigger, {}).ok(),
                "case34 append edit triggers full MANIFEST snapshot");
            const auto compacted_state = compacted.WalGenerations();
            Check(compacted_state.find(first_generation) == compacted_state.end() &&
                compacted_state.find(next_generation) != compacted_state.end(),
                "case34 full snapshot omits obsolete generation but retains active generation");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case35: MANIFEST is authoritative for a tracked generation high-water mark.
    // Removing the highest published segment must fail Open even when segment 0
    // remains and the legacy wal.log placeholder is present.
    // ------------------------------------------------------------------------
    void TestDbRejectsMissingManifestTrackedHighestWalSegment() {
        const fs::path dir = Root() / "missing_manifest_tracked_wal_highest";
        fs::remove_all(dir);
        fs::create_directories(dir);
        { std::ofstream legacy(dir / "wal.log", std::ios::binary); }
        uint64_t generation = 0;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case35 initialize MANIFEST for tracked WAL fixture");
            Check(versions.NewFileNumber(&generation).ok() && generation != 0,
                "case35 reserve tracked WAL generation number");
            { std::ofstream segment0(dir / ("WAL-" +
                std::to_string(generation) + ".log"), std::ios::binary); }
            lsm::VersionEdit edit;
            edit.EnableWalTracking(0);
            edit.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, generation);
            edit.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kPublishSegment, generation, 1);
            Check(versions.LogAndApply(&edit, {}).ok(),
                "case35 MANIFEST commits segment 1 as published");
        }
        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case35 DB Open rejects missing highest MANIFEST-published segment");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case36: orphaned numbered WAL files still occupy the global file-number
    // namespace; reopening must not reuse their generation identity.
    // ------------------------------------------------------------------------
    void TestOrphanWalGenerationAdvancesFileNumber() {
        const fs::path dir = Root() / "orphan_wal_advances_file_number";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case36 initialize empty MANIFEST before orphan WAL fixture");
        }
        { std::ofstream orphan(dir / "WAL-900_3.log", std::ios::binary); }
        {
            lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
            Check(reopened.Recover().ok(),
                "case36 reopen scans orphan WAL generation filename");
            uint64_t allocated = 0;
            Check(reopened.NewFileNumber(&allocated).ok() && allocated > 900,
                "case36 allocator never reuses orphan WAL generation number");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case37: the MANIFEST's legacy cutoff is explicit. Older untracked WALs
    // remain in the legacy/unverified replay set, but a nonempty untracked
    // generation above that cutoff is an integrity failure.
    // ------------------------------------------------------------------------
    void TestDbRejectsUntrackedWalAboveLegacyCutoff() {
        const fs::path dir = Root() / "untracked_wal_above_legacy_cutoff";
        fs::remove_all(dir);
        fs::create_directories(dir);
        { std::ofstream legacy(dir / "wal.log", std::ios::binary); }
        { std::ofstream old_numbered(dir / "WAL-5.log", std::ios::binary); }
        uint64_t tracked_generation = 0;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case37 initialize MANIFEST for legacy cutoff fixture");
            for (int attempt = 0; attempt < 8 && tracked_generation <= 5; ++attempt) {
                const lsm::Status reserve_status =
                    versions.NewFileNumber(&tracked_generation);
                Check(reserve_status.ok(),
                    "case37 reserve a new tracked generation number");
                if (!reserve_status.ok()) {
                    fs::remove_all(dir);
                    return;
                }
            }
            Check(tracked_generation > 5,
                "case37 tracked generation is above the legacy cutoff");
            if (tracked_generation <= 5) {
                fs::remove_all(dir);
                return;
            }
            { std::ofstream active(dir / ("WAL-" +
                std::to_string(tracked_generation) + ".log"), std::ios::binary); }
            lsm::VersionEdit edit;
            edit.EnableWalTracking(5);
            edit.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, tracked_generation);
            Check(versions.LogAndApply(&edit, {}).ok(),
                "case37 commit tracking marker with explicit legacy cutoff");
        }
        { std::ofstream untracked(dir / "WAL-7.log", std::ios::binary); untracked << "x"; }
        Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
            "case37 DB Open rejects nonempty untracked generation above legacy cutoff");
        fs::remove_all(dir);
    }

    // case38: File-number reservation may trigger MANIFEST snapshot compaction.
    // The just-returned number must remain reserved for the caller's WAL generation.
    void TestFileNumberReservationSnapshotDoesNotConsumeAllocatedWalNumber() {
        const fs::path dir = Root() / "file_number_reservation_snapshot";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.file_number_reservation_size = 1;
        opt.manifest_compaction_records = 1;
        opt.manifest_compaction_bytes = 0;

        uint64_t generation = 0;
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case38 initialize VersionSet before reservation-triggered snapshot");
            Check(versions.NewFileNumber(&generation).ok() && generation != 0,
                "case38 allocate a file number while MANIFEST compaction threshold is one");
            lsm::VersionEdit create;
            create.EnableWalTracking(0);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, generation, 0);
            Check(versions.LogAndApply(&create, {}).ok(),
                "case38 allocated number remains inside persisted reservation after snapshot");
            const auto states = versions.WalGenerations();
            const auto found = states.find(generation);
            Check(versions.WalTrackingEnabled() && found != states.end() &&
                !found->second.obsolete && found->second.highest_segment == 0,
                "case38 MANIFEST tracks the exact allocated generation");
        }

        {
            lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
            Check(reopened.Recover().ok(),
                "case38 reopen after reservation-triggered snapshot");
            const auto states = reopened.WalGenerations();
            Check(reopened.WalTrackingEnabled() && states.count(generation) == 1,
                "case38 snapshot preserves the created WAL generation");
            uint64_t next = 0;
            Check(reopened.NewFileNumber(&next).ok() && next > generation,
                "case38 next allocation cannot reuse or precede the WAL generation");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case40: kSnapshot is a MANIFEST base-image operation and must not appear
    // in an appended transition record.
    // ------------------------------------------------------------------------
    void TestWalGenerationSnapshotOnlyAllowedInInitialManifestRecord() {
        const fs::path dir = Root() / "wal_snapshot_only_initial_record";
        fs::remove_all(dir);
        fs::create_directories(dir);
        uint64_t first_generation = 0;
        uint64_t forged_generation = 0;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case40 initialize MANIFEST with its base snapshot record");
            Check(versions.NewFileNumber(&first_generation).ok() && first_generation != 0,
                "case40 reserve first generation number");
            lsm::VersionEdit create;
            create.EnableWalTracking(0);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, first_generation, 0);
            Check(versions.LogAndApply(&create, {}).ok(),
                "case40 append legal WAL generation create transition");
            Check(versions.NewFileNumber(&forged_generation).ok() &&
                forged_generation > first_generation,
                "case40 reserve a later generation number for forged snapshot event");
        }
        lsm::VersionEdit forged;
        forged.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kSnapshot, forged_generation, 0);
        AppendBytes(ManifestPath(dir), EncodeRecord(forged));
        lsm::Options reopen_options;
        reopen_options.db_path = dir.generic_string();
        lsm::VersionSet reopened(dir.generic_string(), reopen_options, nullptr);
        const lsm::Status recovered = reopened.Recover();
        Check(recovered.IsCorruption(),
            "case40 appended kSnapshot event is rejected as invalid MANIFEST transition");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case41: The first MANIFEST record is a base image; it cannot bootstrap a
    // generation with kCreate (only kSnapshot entries belong in that record).
    // ------------------------------------------------------------------------
    void TestWalGenerationInitialRecordRejectsCreateTransition() {
        const fs::path dir = Root() / "wal_initial_record_rejects_create";
        fs::remove_all(dir);
        fs::create_directories(dir);
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case41 initialize a fresh MANIFEST base image");
        }

        // Replace the one-record base image with a structurally valid record
        // that tries to introduce a generation via kCreate. Its file number is
        // below the declared next-file-number watermark, so rejection must come
        // from the base-image/transition distinction, not number validation.
        constexpr uint64_t generation = 2;
        lsm::VersionEdit forged_base;
        forged_base.SetNextFileNumber(generation + 1);
        forged_base.EnableWalTracking(0);
        forged_base.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kCreate, generation, 0);
        {
            std::ofstream out(ManifestPath(dir), std::ios::binary | std::ios::trunc);
            const std::string record = EncodeRecord(forged_base);
            out.write(record.data(), static_cast<std::streamsize>(record.size()));
        }

        lsm::Options reopen_options;
        reopen_options.db_path = dir.generic_string();
        lsm::VersionSet reopened(dir.generic_string(), reopen_options, nullptr);
        const lsm::Status recovered = reopened.Recover();
        Check(recovered.IsCorruption(),
            "case41 initial MANIFEST record cannot contain kCreate transition");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case42: A newly-created active WAL generation cannot be below the
    // MANIFEST replay floor, even when its file number is otherwise reserved.
    // ------------------------------------------------------------------------
    void TestWalGenerationCreateBelowReplayFloorIsRejected() {
        const fs::path dir = Root() / "wal_create_below_replay_floor";
        fs::remove_all(dir);
        fs::create_directories(dir);
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case42 initialize a fresh MANIFEST base image");
        }

        // This is a later incremental record, not the base snapshot. The
        // generation number is valid and reserved, but lies below LogNumber.
        lsm::VersionEdit forged;
        forged.SetLogNumber(100);
        forged.SetNextFileNumber(101);
        forged.EnableWalTracking(0);
        forged.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kCreate, 99, 0);
        AppendBytes(ManifestPath(dir), EncodeRecord(forged));

        lsm::Options reopen_options;
        reopen_options.db_path = dir.generic_string();
        lsm::VersionSet reopened(dir.generic_string(), reopen_options, nullptr);
        const lsm::Status recovered = reopened.Recover();
        Check(recovered.IsCorruption(),
            "case42 active WAL generation below replay floor is rejected");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case43: Advancing LogNumber must obsolete every generation below the
    // resulting replay floor in the same VersionEdit transaction.
    // ------------------------------------------------------------------------
    void TestWalReplayFloorAdvanceRequiresObsoleteTransition() {
        const fs::path dir = Root() / "wal_floor_requires_obsolete";
        fs::remove_all(dir);
        fs::create_directories(dir);
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case43 initialize a fresh MANIFEST base image");
        }

        lsm::VersionEdit create;
        create.SetLogNumber(99);
        create.SetNextFileNumber(100);
        create.EnableWalTracking(0);
        create.AddWalGeneration(
            lsm::VersionEdit::WalGenerationAction::kCreate, 99, 0);
        AppendBytes(ManifestPath(dir), EncodeRecord(create));

        // This edit advances the floor but omits kObsolete(99). It must be
        // rejected by the MANIFEST state machine itself, not deferred to DB Open.
        lsm::VersionEdit advance;
        advance.SetLogNumber(100);
        AppendBytes(ManifestPath(dir), EncodeRecord(advance));

        lsm::Options reopen_options;
        reopen_options.db_path = dir.generic_string();
        lsm::VersionSet reopened(dir.generic_string(), reopen_options, nullptr);
        const lsm::Status recovered = reopened.Recover();
        Check(recovered.IsCorruption(),
            "case43 replay floor cannot pass an active WAL generation");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case44: Durable WAL sequence boundaries must increase in physical replay
    // order, both across segments of one generation and across generations.
    // ------------------------------------------------------------------------
    void TestWalDurableSequenceBoundariesFollowReplayOrder() {
        const auto run_case = [](const std::string& suffix,
            bool cross_generation) {
            const fs::path dir = Root() / suffix;
            fs::remove_all(dir);
            fs::create_directories(dir);
            constexpr uint64_t first_generation = 2;
            constexpr uint64_t second_generation = 3;
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
                Check(versions.Recover().ok(),
                    "case44 initialize MANIFEST base image");
                lsm::VersionEdit create;
                create.SetLogNumber(first_generation);
                create.SetNextFileNumber(second_generation + 1);
                create.EnableWalTracking(0);
                create.AddWalGeneration(
                    lsm::VersionEdit::WalGenerationAction::kCreate,
                    first_generation, 0);
                if (cross_generation) {
                    create.AddWalGeneration(
                        lsm::VersionEdit::WalGenerationAction::kCreate,
                        second_generation, 0);
                } else {
                    create.AddWalGeneration(
                        lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                        first_generation, 1);
                }
                Check(versions.LogAndApply(&create, {}).ok(),
                    "case44 create tracked generations/segments");
            }

            lsm::VersionEdit invalid;
            if (cross_generation) {
                invalid.AddWalDurableBoundary(first_generation, 0, 128, 20);
                invalid.AddWalDurableBoundary(second_generation, 0, 128, 19);
            } else {
                invalid.AddWalDurableBoundary(first_generation, 0, 128, 20);
                invalid.AddWalDurableBoundary(first_generation, 1, 128, 19);
            }
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
                Check(versions.Recover().ok(),
                    "case44 reopen before invalid runtime boundary");
                const auto before = ReadBytes(ManifestPath(dir));
                const auto status = versions.LogAndApply(&invalid, {});
                Check(status.code() == lsm::Code::kInvalidArgument,
                    "case44 runtime rejects regressing durable sequence boundary");
                Check(ReadBytes(ManifestPath(dir)) == before,
                    "case44 rejected boundary is not appended to MANIFEST");
            }

            AppendBytes(ManifestPath(dir), EncodeRecord(invalid));
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
                Check(reopened.Recover().IsCorruption(),
                    "case44 recovery rejects regressing durable sequence boundary");
            }
            fs::remove_all(dir);
        };
        run_case("wal_boundary_segment_sequence_regression", false);
        run_case("wal_boundary_generation_sequence_regression", true);
    }

    // ------------------------------------------------------------------------
    // case45: A later sealed segment may finish Sync and commit its boundary
    // before an earlier sealed segment; final replay order must still be valid.
    // ------------------------------------------------------------------------
    void TestWalDurableBoundaryCallbacksMayCommitOutOfOrder() {
        const fs::path dir = Root() / "wal_boundary_out_of_order_callbacks";
        fs::remove_all(dir);
        fs::create_directories(dir);
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case45 initialize MANIFEST base image");
            lsm::VersionEdit create;
            create.SetLogNumber(2);
            create.SetNextFileNumber(3);
            create.EnableWalTracking(0);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, 2, 0);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kPublishSegment, 2, 1);
            Check(versions.LogAndApply(&create, {}).ok(),
                "case45 create two tracked segments");
            lsm::VersionEdit later_segment;
            later_segment.AddWalDurableBoundary(2, 1, 256, 20);
            Check(versions.LogAndApply(&later_segment, {}).ok(),
                "case45 later segment boundary may commit first");
            lsm::VersionEdit earlier_segment;
            earlier_segment.AddWalDurableBoundary(2, 0, 128, 10);
            Check(versions.LogAndApply(&earlier_segment, {}).ok(),
                "case45 earlier segment boundary may commit afterward");
        }
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            lsm::VersionSet reopened(dir.generic_string(), opt, nullptr);
            Check(reopened.Recover().ok(),
                "case45 out-of-order boundary commits recover successfully");
            const auto generations = reopened.WalGenerations();
            const auto found = generations.find(2);
            Check(found != generations.end() &&
                found->second.durable_segments.at(0).last_sequence == 10 &&
                found->second.durable_segments.at(1).last_sequence == 20,
                "case45 recovered boundaries remain strictly ordered by segment");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case39: A legacy WAL-only directory without CURRENT must be replayed,
    // not mistaken for an empty database and silently abandoned.
    // WAL-D2: legacy 数据目录的升级必须走显式迁移入口；迁移完成后普通
    // Open 应能直接重开（tracking 已启用，不再是 legacy）。
    // ------------------------------------------------------------------------
    void TestLegacyWalOnlyDirectoryWithoutCurrentRecoversData() {
        const fs::path dir = Root() / "legacy_wal_only_without_current";
        fs::remove_all(dir);
        fs::create_directories(dir);
        const fs::path wal_path = dir / "wal.log";
        {
            lsm::WAL wal(wal_path.generic_string(), true, 1);
            Check(wal.OpenStatus().ok(),
                "case39 standalone legacy WAL opens before database metadata exists");
            uint64_t sequence = 0;
            Check(wal.Append("recovered-key", "recovered-value",
                lsm::RecordType::kValue, &sequence, true).ok() && sequence == 1,
                "case39 WAL record is synchronously appended with sequence one");
            Check(wal.StopAndSync().ok(),
                "case39 WAL final sync succeeds before simulated metadata absence");
        }
        bool only_legacy_wal = true;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.path().filename() != "wal.log") only_legacy_wal = false;
        }
        Check(!fs::exists(dir / "CURRENT") && only_legacy_wal,
            "case39 fixture contains exactly wal.log and no CURRENT/MANIFEST");

        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            // WAL-D2: 普通 Open 对 legacy 数据目录必须 fail-closed 拒开。
            bool refused = false;
            try {
                lsm::DB db(opt);
            }
            catch (const std::exception& e) {
                refused = std::string(e.what()).find("legacy WAL") != std::string::npos;
            }
            Check(refused,
                "case39 ordinary Open refuses legacy WAL-only directory (fail-closed)");
            // 拒开不得先落空 MANIFEST/CURRENT。否则目录从“只有 wal.log”
            // 变成空版本，后续只读打开会看不到 WAL 里的已确认值。
            bool still_only_wal = !fs::exists(dir / "CURRENT") &&
                !fs::exists(dir / "MANIFEST-1");
            for (const auto& entry : fs::directory_iterator(dir)) {
                const auto name = entry.path().filename().string();
                if (name != "wal.log" && name != "LOCK") still_only_wal = false;
            }
            Check(still_only_wal,
                "case39 refused Open does not create CURRENT or MANIFEST");
            {
                auto readonly = lsm::DB::OpenReadOnly(opt);
                std::string readonly_value;
                const auto readonly_st = readonly->Get("recovered-key", &readonly_value);
                Check(readonly_st.ok() && readonly_value == "recovered-value",
                    "case39 read-only open replays wal.log without writing metadata");
            }
            Check(!fs::exists(dir / "CURRENT"),
                "case39 read-only salvage does not create CURRENT");
            auto db = lsm::DB::MigrateLegacyWalTracking(opt);
            std::string value;
            const auto st = db->Get("recovered-key", &value);
            Check(st.ok() && value == "recovered-value",
                "case39 explicit migration replays and preserves acknowledged value");
        }
        {
            // 迁移已持久化 tracking 元数据：普通 Open 直接重开且数据完整。
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            lsm::DB db(opt);
            std::string value;
            const auto st = db.Get("recovered-key", &value);
            Check(st.ok() && value == "recovered-value",
                "case39 ordinary Open succeeds after explicit migration");
        }
        fs::remove_all(dir);
    }
    // ------------------------------------------------------------------------
    // case47: CURRENT rename may complete before its directory Sync fails.
    // The VersionSet must freeze, and reopen must recover a complete snapshot
    // that retains WAL generation high-water and durable boundary metadata.
    // ------------------------------------------------------------------------
    void TestWalMetadataSurvivesSnapshotCurrentSyncDirFailure() {
        const fs::path dir = Root() / "wal_snapshot_current_syncdir_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.manifest_compaction_records = 100000;
        opt.manifest_compaction_bytes = 0;
        uint64_t generation = 0;
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case47 initialize VersionSet");
            Check(versions.NewFileNumber(&generation).ok(),
                "case47 reserve WAL generation");
            lsm::VersionEdit create;
            create.EnableWalTracking(0);
            create.SetLogNumber(generation);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, generation, 0);
            Check(versions.LogAndApply(&create, {}).ok(),
                "case47 commit tracked generation");
            lsm::VersionEdit publish;
            publish.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                generation, 1);
            Check(versions.LogAndApply(&publish, {}).ok(),
                "case47 publish segment one");
            lsm::VersionEdit boundary;
            boundary.AddWalDurableBoundary(generation, 1, 384, 1);
            Check(versions.LogAndApply(&boundary, {}).ok(),
                "case47 persist durable boundary");
        }

        opt.manifest_compaction_records = 1;
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case47 reopen before forced snapshot");
            auto plan = std::make_shared<test::FaultPlan>();
            // Snapshot creation syncs the new MANIFEST directory entry first;
            // CURRENT rename then has its own directory Sync as the second call.
            plan->ArmAfter(test::FaultPoint::kSyncDir, dir.generic_string(), 1);
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);

            lsm::VersionEdit trigger;
            trigger.SetLastSequence(1);
            const auto commit = versions.LogAndApply(&trigger, {});
            Check(!commit.ok(),
                "case47 CURRENT post-rename directory Sync failure is reported");
            Check(!plan->IsArmed(),
                "case47 second directory Sync fault was consumed");
            Check(versions.CommitStateUncertain(),
                "case47 post-rename SyncDir failure freezes commit state");
            const std::string current = ReadBytes(dir / "CURRENT");
            Check(current.find("MANIFEST-") == 0,
                "case47 renamed CURRENT contains a complete MANIFEST identity");
            Check(fs::exists(dir / current),
                "case47 renamed CURRENT target is a complete existing snapshot");
        }

        {
            lsm::VersionSet recovered(dir.generic_string(), opt, nullptr);
            Check(recovered.Recover().ok(),
                "case47 reopen resolves the renamed complete snapshot");
            const auto states = recovered.WalGenerations();
            const auto found = states.find(generation);
            Check(found != states.end() && !found->second.obsolete &&
                found->second.highest_segment == 1 &&
                found->second.durable_segments.count(1) == 1 &&
                found->second.durable_segments.at(1).has_durable_boundary &&
                found->second.durable_segments.at(1).durable_size == 384 &&
                found->second.durable_segments.at(1).last_sequence == 1,
                "case47 snapshot recovery preserves exact WAL metadata");
            Check(recovered.LastSequence() == 1,
                "case47 snapshot recovery preserves committed last sequence");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case46: A failed CURRENT rename during post-commit snapshot rewrite must
    // leave the old MANIFEST authoritative, including WAL generation high-water
    // and durable boundaries. Reopen must recover that state from the old log.
    // ------------------------------------------------------------------------
    void TestWalMetadataSurvivesSnapshotCurrentRenameFailure() {
        const fs::path dir = Root() / "wal_snapshot_current_rename_failure";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.manifest_compaction_records = 100000;
        opt.manifest_compaction_bytes = 0;

        uint64_t generation = 0;
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case46 initialize VersionSet before snapshot failure");
            Check(versions.NewFileNumber(&generation).ok(),
                "case46 reserve tracked WAL generation");
            lsm::VersionEdit create;
            create.EnableWalTracking(0);
            create.SetLogNumber(generation);
            create.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kCreate, generation, 0);
            Check(versions.LogAndApply(&create, {}).ok(),
                "case46 commit tracked WAL generation");
            lsm::VersionEdit publish;
            publish.AddWalGeneration(
                lsm::VersionEdit::WalGenerationAction::kPublishSegment,
                generation, 1);
            Check(versions.LogAndApply(&publish, {}).ok(),
                "case46 publish segment high-water");
            lsm::VersionEdit boundary;
            boundary.AddWalDurableBoundary(generation, 1, 256, 1);
            Check(versions.LogAndApply(&boundary, {}).ok(),
                "case46 commit segment durable boundary");
        }

        // Force the next committed edit to request snapshot rewrite. Rename
        // failure happens after the edit itself is durably appended to old MANIFEST.
        opt.manifest_compaction_records = 1;
        {
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            Check(versions.Recover().ok(),
                "case46 reopen old MANIFEST before forced snapshot");
            const std::string old_current = ReadBytes(dir / "CURRENT");
            const std::string old_manifest_path =
                (dir / old_current).generic_string();
            Check(fs::exists(old_manifest_path),
                "case46 old CURRENT target exists before rewrite");
            auto plan = std::make_shared<test::FaultPlan>();
            plan->Arm(test::FaultPoint::kRenameFile, "CURRENT");
            test::FaultInjectingFileSystem injected(
                lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);

            lsm::VersionEdit trigger;
            trigger.SetLastSequence(1);
            Check(versions.LogAndApply(&trigger, {}).ok(),
                "case46 durable edit succeeds despite best-effort snapshot rename failure");
            Check(!plan->IsArmed(),
                "case46 CURRENT rename fault is consumed");
            Check(ReadBytes(dir / "CURRENT") == old_current,
                "case46 failed rename leaves old CURRENT authoritative");
            Check(fs::exists(old_manifest_path),
                "case46 old MANIFEST remains available after failed rename");
            const auto state = versions.WalGenerations();
            const auto found = state.find(generation);
            Check(found != state.end() && !found->second.obsolete &&
                found->second.highest_segment == 1 &&
                found->second.durable_segments.count(1) == 1 &&
                found->second.durable_segments.at(1).durable_size == 256 &&
                found->second.durable_segments.at(1).last_sequence == 1,
                "case46 in-memory WAL metadata survives failed snapshot rewrite");
            Check(!versions.CommitStateUncertain(),
                "case46 pre-rename failure is not an ambiguous CURRENT commit");
        }

        {
            lsm::VersionSet recovered(dir.generic_string(), opt, nullptr);
            Check(recovered.Recover().ok(),
                "case46 reopen recovers from old authoritative MANIFEST");
            const auto state = recovered.WalGenerations();
            const auto found = state.find(generation);
            Check(found != state.end() && !found->second.obsolete &&
                found->second.highest_segment == 1 &&
                found->second.durable_segments.count(1) == 1 &&
                found->second.durable_segments.at(1).has_durable_boundary &&
                found->second.durable_segments.at(1).durable_size == 256 &&
                found->second.durable_segments.at(1).last_sequence == 1,
                "case46 recovered WAL high-water and durable boundary remain exact");
            Check(recovered.LastSequence() == 1,
                "case46 last sequence from triggering edit survives reopen");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case48: WAL-D2 legacy 迁移矩阵——含数据的 legacy MANIFEST+wal.log 目录：
    //   普通 Open fail-closed 拒开（消息含 migration 提示）；
    //   只读打开可抢救数据（不受迁移闸门限制）；
    //   显式迁移成功且数据完整、可继续写；
    //   迁移后普通 Open 直接重开且全部数据可读。
    // ------------------------------------------------------------------------
    void TestLegacyDatabaseExplicitMigrationMatrix() {
        const fs::path dir = Root() / "legacy_explicit_migration_matrix";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;

        // 夹具：legacy MANIFEST（无 tracking 标记）+ 已确认的 wal.log 数据。
        {
            lsm::VersionSet legacy_versions(dir.generic_string(), opt, nullptr);
            Check(legacy_versions.Recover().ok(),
                "case48 initialize legacy MANIFEST without WAL tracking");
            Check(!legacy_versions.WalTrackingEnabled(),
                "case48 fixture retains legacy replay-floor semantics");
        }
        {
            lsm::WAL wal((dir / "wal.log").generic_string(), true, 1);
            Check(wal.OpenStatus().ok(), "case48 create legacy WAL");
            uint64_t seq = 0;
            Check(wal.Append("legacy-key-1", "value-1",
                lsm::RecordType::kValue, &seq, true).ok() && seq == 1,
                "case48 append first acknowledged legacy record");
            Check(wal.Append("legacy-key-2", "value-2",
                lsm::RecordType::kValue, &seq, true).ok() && seq == 2,
                "case48 append second acknowledged legacy record");
            Check(wal.StopAndSync().ok(), "case48 legacy WAL final sync");
        }

        // 普通 Open：fail-closed 拒开，且消息指向显式迁移入口。
        {
            bool refused = false;
            std::string message;
            try {
                lsm::DB db(opt);
            }
            catch (const std::exception& e) {
                refused = true;
                message = e.what();
            }
            Check(refused &&
                message.find("legacy WAL") != std::string::npos &&
                message.find("MigrateLegacyWalTracking") != std::string::npos,
                "case48 ordinary Open refuses legacy database with migration hint");
        }

        // 只读打开：不受迁移闸门限制，legacy 数据可抢救。
        {
            auto ro = lsm::DB::OpenReadOnly(opt);
            std::string value;
            Check(ro->Get("legacy-key-1", &value).ok() && value == "value-1",
                "case48 read-only open rescues legacy data without migration");
        }

        // 显式迁移：数据完整且可继续写。
        {
            auto db = lsm::DB::MigrateLegacyWalTracking(opt);
            std::string value;
            Check(db->Get("legacy-key-1", &value).ok() && value == "value-1" &&
                db->Get("legacy-key-2", &value).ok() && value == "value-2",
                "case48 explicit migration preserves all acknowledged legacy data");
            Check(db->Put("post-migration-key", "post-migration-value",
                lsm::WriteOptions{true}).ok(),
                "case48 migrated database accepts new synchronous writes");
        }

        // 迁移已持久化：普通 Open 重开，legacy 与新写数据全部可读。
        {
            lsm::DB db(opt);
            std::string value;
            Check(db.Get("legacy-key-1", &value).ok() && value == "value-1" &&
                db.Get("legacy-key-2", &value).ok() && value == "value-2" &&
                db.Get("post-migration-key", &value).ok() &&
                value == "post-migration-value",
                "case48 ordinary reopen after migration preserves all data");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case49: WAL-D2 迁移幂等——对已 tracking 的库调用 MigrateLegacyWalTracking
    // 等价于普通 Open：成功打开、数据完整、可继续写、再普通重开正常。
    // ------------------------------------------------------------------------
    void TestMigrationApiIdempotentOnTrackedDatabase() {
        const fs::path dir = Root() / "migration_api_idempotent_tracked";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        {
            lsm::DB db(opt);
            Check(db.Put("tracked-key", "tracked-value",
                lsm::WriteOptions{true}).ok(),
                "case49 fresh database writes synchronously (auto tracking)");
        }
        {
            auto db = lsm::DB::MigrateLegacyWalTracking(opt);
            std::string value;
            Check(db->Get("tracked-key", &value).ok() && value == "tracked-value",
                "case49 migration API on tracked database behaves like ordinary Open");
            Check(db->Put("second-key", "second-value",
                lsm::WriteOptions{true}).ok(),
                "case49 idempotent migration instance accepts new writes");
        }
        {
            lsm::DB db(opt);
            std::string value;
            Check(db.Get("tracked-key", &value).ok() && value == "tracked-value" &&
                db.Get("second-key", &value).ok() && value == "second-value",
                "case49 ordinary reopen after idempotent migration preserves data");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case50: MF-D1 孤儿 MANIFEST 清理——CURRENT 未指向的严格编号 MANIFEST
    // 在读写打开时回收（兑现 WriteSnapshotLocked 的回收兜底注释）；当前
    // MANIFEST 与修复备份（.corrupt-bak）绝不误删；孤儿 SST 清理不回退；
    // 数据完整且可续写、再重开可读。
    // ------------------------------------------------------------------------
    void TestRecoverCleansOrphanManifestButKeepsBackup() {
        const fs::path dir = Root() / "orphan_manifest_cleanup";
        fs::remove_all(dir);
        fs::create_directories(dir);
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        {
            lsm::DB db(opt);
            for (int i = 0; i < 8; ++i)
                Check(db.Put(Key(i), Val(i), lsm::WriteOptions{true}).ok(),
                    "case50 initial synchronous writes");
            Check(db.Flush().ok(), "case50 flush creates durable SST");
        }

        // 读 CURRENT 定位当前 MANIFEST 号（剥尾部换行，与 Recover 同口径）。
        std::string current_name;
        {
            std::ifstream in((dir / "CURRENT").generic_string(), std::ios::binary);
            Check(in.good(), "case50 CURRENT exists after close");
            std::getline(in, current_name);
            while (!current_name.empty() &&
                (current_name.back() == '\n' || current_name.back() == '\r'))
                current_name.pop_back();
        }
        Check(current_name.rfind("MANIFEST-", 0) == 0,
            "case50 CURRENT names a MANIFEST");
        const uint64_t current_number =
            std::strtoull(current_name.c_str() + 9, nullptr, 10);

        // 布置三类文件：孤儿 MANIFEST（模拟快照切换后旧文件删除失败/崩溃
        // 残留）、当前 MANIFEST 的修复备份（严格编号匹配必须跳过）、孤儿 SST。
        const fs::path orphan_manifest =
            dir / ("MANIFEST-" + std::to_string(current_number + 1000));
        const fs::path backup =
            fs::path((dir / current_name).generic_string() + ".corrupt-bak");
        const fs::path orphan_sst =
            dir / (std::to_string(current_number + 2000) + ".sst");
        {
            std::ofstream(orphan_manifest.generic_string(), std::ios::binary)
                << "orphan-manifest";
            std::ofstream(backup.generic_string(), std::ios::binary)
                << "backup-bytes";
            std::ofstream(orphan_sst.generic_string(), std::ios::binary)
                << "orphan-sst";
        }

        {
            lsm::DB db(opt);
            Check(!fs::exists(orphan_manifest),
                "case50 orphan MANIFEST reclaimed on reopen");
            Check(!fs::exists(orphan_sst),
                "case50 orphan SST still reclaimed on reopen");
            Check(fs::exists(backup),
                "case50 repair backup (.corrupt-bak) preserved");
            Check(fs::exists(dir / current_name),
                "case50 current MANIFEST preserved");
            std::string value;
            bool all = true;
            for (int i = 0; i < 8; ++i)
                all = all && db.Get(Key(i), &value).ok() && value == Val(i);
            Check(all, "case50 all acknowledged data readable after orphan cleanup");
            Check(db.Put("post-cleanup-key", "post-cleanup-value",
                lsm::WriteOptions{true}).ok(),
                "case50 writes continue after orphan cleanup");
            Check(db.Flush().ok(), "case50 flush after cleanup");
        }
        {
            lsm::DB db(opt);
            std::string value;
            bool all = true;
            for (int i = 0; i < 8; ++i)
                all = all && db.Get(Key(i), &value).ok() && value == Val(i);
            Check(all && db.Get("post-cleanup-key", &value).ok() &&
                value == "post-cleanup-value",
                "case50 second reopen preserves all data");
            Check(fs::exists(backup),
                "case50 backup still preserved on second reopen");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case51: MF-D3 删除不存在的 SST 文件号必须拒绝——回放折叠与运行期提交
    // 同口径 fail-closed：伪造/损坏的删除编辑不得静默通过（否则内存提交与
    // 重开恢复分叉）。严格拒开不改 MANIFEST 字节；运行期拒绝不追加日志、
    // 不动当前 Version；恢复原始字节后数据完整可读。
    // ------------------------------------------------------------------------
    void TestDeleteNonexistentSstRejected() {
        // ---- 回放侧: CRC 合法的删除编辑指向从未存在的文件号 ----
        {
            const fs::path dir = Root() / "delete_nonexistent_sst_replay";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            uint64_t max_number = 0;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() != ".sst") continue;
                try {
                    max_number = std::max(max_number,
                        static_cast<uint64_t>(std::stoull(
                            entry.path().stem().string())));
                } catch (...) {}
            }
            Check(max_number != 0, "case51 locate live SST numbers");
            const fs::path manifest = ManifestPath(dir);
            const std::string original = ReadBytes(manifest);
            lsm::VersionEdit forged;
            forged.DeleteFile(0, max_number + 1000);  // 从未分配过的文件号
            AppendBytes(manifest, EncodeRecord(forged));
            const std::string corrupted = ReadBytes(manifest);
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
                "case51 replay rejects DeleteFile of a nonexistent SST number");
            Check(ReadBytes(manifest) == corrupted && corrupted.size() > original.size(),
                "case51 strict rejection leaves MANIFEST bytes untouched");
            {
                std::ofstream out(manifest, std::ios::binary | std::ios::trunc);
                out.write(original.data(), static_cast<std::streamsize>(original.size()));
            }
            {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                opt.memtable_bytes = 64ull * 1024 * 1024;
                lsm::DB db(opt);
                CheckKeys(db, 5, "case51 original data readable after restoring MANIFEST");
            }
            fs::remove_all(dir);
        }
        // ---- 回放侧: 先合法删除再重复删除（折叠后已不存在） ----
        {
            const fs::path dir = Root() / "delete_already_removed_sst_replay";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            uint64_t file_number = 0;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() == ".sst") {
                    file_number = std::stoull(entry.path().stem().string());
                    break;
                }
            }
            Check(file_number != 0, "case51 locate the live SST for double delete");
            lsm::VersionEdit first_delete;
            first_delete.DeleteFile(0, file_number);
            AppendBytes(ManifestPath(dir), EncodeRecord(first_delete));
            lsm::VersionEdit second_delete;
            second_delete.DeleteFile(0, file_number);
            AppendBytes(ManifestPath(dir), EncodeRecord(second_delete));
            Check(!TryOpen(dir, lsm::ManifestRecoveryMode::kStrict),
                "case51 replay rejects deleting an already-removed SST number");
            fs::remove_all(dir);
        }
        // ---- 运行期: LogAndApply 拒绝不存在文件号，日志与版本不动 ----
        {
            const fs::path dir = Root() / "delete_nonexistent_sst_runtime";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            const lsm::Status recovered = versions.Recover();
            Check(recovered.ok(), "case51 recover VersionSet fixture for runtime check");
            if (!recovered.ok()) {
                fs::remove_all(dir);
                return;
            }
            uint64_t max_number = 0;
            size_t live_files = 0;
            for (const auto& level : versions.Current()->levels) {
                live_files += level.size();
                for (const auto& f : level)
                    max_number = std::max(max_number, f.number);
            }
            lsm::VersionEdit forged;
            forged.DeleteFile(0, max_number + 1000);
            const std::string manifest_before = ReadBytes(ManifestPath(dir));
            const lsm::Status status = versions.LogAndApply(&forged, {});
            Check(!status.ok(),
                "case51 runtime LogAndApply rejects deleting a nonexistent SST number");
            size_t live_after = 0;
            for (const auto& level : versions.Current()->levels)
                live_after += level.size();
            Check(live_after == live_files,
                "case51 rejected delete leaves current Version unchanged");
            Check(ReadBytes(ManifestPath(dir)) == manifest_before,
                "case51 rejected delete is not appended to MANIFEST");
            fs::remove_all(dir);
        }
    }

    // ------------------------------------------------------------------------
    // case52: B16 开库/提交期抽样 max-seq 交叉校验。伪造 SST 携带 seq=100 的
    // 记录：tag6 last_sequence 低于真实记录 → 拒开；MANIFEST LastSequence 低于
    // 真实记录 → 拒开；正确元数据 → 可开可读；运行期 LogAndApply 同口径拒绝
    // 且不追加 MANIFEST。抽样口径=首/末数据块+Meta（ValidateKeyRange 顺带，
    // 零额外 I/O）；全量覆盖由 VerifyIntegrity(kLiveSst) 提供。
    // ------------------------------------------------------------------------
    void TestOpenTimeSequenceCrossCheck() {
        // 功能: 在已建库目录直接构建一张伪造 SST（seq=100），返回文件号与大小。
        const auto build_forged_sst = [](const fs::path& dir,
                uint64_t* number_out, uint64_t* size_out) {
            uint64_t max_number = 0;
            for (const auto& entry : fs::directory_iterator(dir)) {
                if (entry.path().extension() != ".sst") continue;
                try {
                    max_number = std::max(max_number,
                        static_cast<uint64_t>(std::stoull(
                            entry.path().stem().string())));
                } catch (...) {}
            }
            const uint64_t forged_number = max_number + 1;
            lsm::Options bopt;
            bopt.db_path = dir.generic_string();
            const fs::path sst_path = dir / (std::to_string(forged_number) + ".sst");
            {
                lsm::TableBuilder builder(sst_path.generic_string(), bopt);
                builder.Add(lsm::Slice(lsm::MakeInternalKey(
                        "zzz-key", 100, lsm::ValueType::kValue)),
                    lsm::Slice("forged-value"));
                Check(builder.Finish().ok(), "case52 forged SST build succeeds");
            }
            *number_out = forged_number;
            *size_out = fs::file_size(sst_path);
        };
        // 功能: 宽 bounds（覆盖 zzz-key，合法 internal-key 域）。
        const std::string wide_smallest = lsm::MakeInternalKey(
            "zzz-key", lsm::kMaxAssignableSequenceNumber, lsm::ValueType::kValue);
        const std::string wide_largest = lsm::MakeInternalKey(
            "zzz-key", 0, lsm::ValueType::kDeletion);

        // ---- 场景一: tag6 last_sequence=1 低于盘上记录 seq=100 → 拒开 ----
        {
            const fs::path dir = Root() / "open_seq_cross_file_bound";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            uint64_t number = 0, size = 0;
            build_forged_sst(dir, &number, &size);
            lsm::VersionEdit edit;
            // MANIFEST LastSequence 抬到 100，保证只触发每文件判据。
            edit.SetLastSequence(100);
            edit.AddFile(0, number, wide_smallest, wide_largest, size,
                /*last_sequence=*/1);
            AppendBytes(ManifestPath(dir), EncodeRecord(edit));
            bool rejected = false;
            try {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                opt.memtable_bytes = 64ull * 1024 * 1024;
                lsm::DB db(opt);
            } catch (const std::exception& e) {
                rejected = std::string(e.what()).find(
                    "SST last_sequence is below an on-disk record") != std::string::npos;
            }
            Check(rejected,
                "case52 open rejects tag6 last_sequence below on-disk record sequence");
            fs::remove_all(dir);
        }
        // ---- 场景二: MANIFEST LastSequence=50 低于盘上记录 seq=100 → 拒开 ----
        {
            const fs::path dir = Root() / "open_seq_cross_manifest_bound";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            uint64_t number = 0, size = 0;
            build_forged_sst(dir, &number, &size);
            lsm::VersionEdit edit;
            edit.SetLastSequence(50);  // 5 → 50 合法推进，但低于伪造记录
            edit.AddFile(0, number, wide_smallest, wide_largest, size,
                /*last_sequence=*/100);
            AppendBytes(ManifestPath(dir), EncodeRecord(edit));
            bool rejected = false;
            try {
                lsm::Options opt;
                opt.db_path = dir.generic_string();
                opt.memtable_bytes = 64ull * 1024 * 1024;
                lsm::DB db(opt);
            } catch (const std::exception& e) {
                rejected = std::string(e.what()).find(
                    "SST record sequence exceeds MANIFEST LastSequence") != std::string::npos;
            }
            Check(rejected,
                "case52 open rejects record sequence above MANIFEST LastSequence");
            fs::remove_all(dir);
        }
        // ---- 场景三: 正确元数据（LastSequence=100 + tag6=100）→ 可开可读 ----
        {
            const fs::path dir = Root() / "open_seq_cross_consistent";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            uint64_t number = 0, size = 0;
            build_forged_sst(dir, &number, &size);
            lsm::VersionEdit edit;
            edit.SetLastSequence(100);
            edit.AddFile(0, number, wide_smallest, wide_largest, size,
                /*last_sequence=*/100);
            AppendBytes(ManifestPath(dir), EncodeRecord(edit));
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            lsm::DB db(opt);
            CheckKeys(db, 5, "case52 consistent sequence metadata keeps original data");
            std::string got;
            const auto st = db.Get("zzz-key", &got);
            Check(st.ok() && got == "forged-value",
                "case52 consistent sequence metadata exposes the new SST record");
            fs::remove_all(dir);
        }
        // ---- 场景四: 运行期 LogAndApply 伪造低 tag6 → 拒绝且 MANIFEST 不变 ----
        {
            const fs::path dir = Root() / "open_seq_cross_runtime";
            fs::remove_all(dir);
            MakeFlushedDb(dir, 5);
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.memtable_bytes = 64ull * 1024 * 1024;
            lsm::VersionSet versions(dir.generic_string(), opt, nullptr);
            const lsm::Status recovered = versions.Recover();
            Check(recovered.ok(), "case52 recover VersionSet fixture for runtime check");
            if (recovered.ok()) {
                // Recover 的孤儿清理（MF-D1）会删除 MANIFEST 未引用的 SST——
                // 伪造文件必须在 Recover 之后构建，才能留到运行期提交校验。
                uint64_t number = 0, size = 0;
                build_forged_sst(dir, &number, &size);
                const auto reader = lsm::TableReader::Open(
                    (dir / (std::to_string(number) + ".sst")).generic_string(), nullptr);
                Check(reader != nullptr, "case52 open forged SST reader for runtime check");
                lsm::VersionEdit edit;
                edit.SetLastSequence(100);
                edit.AddFile(0, number, wide_smallest, wide_largest, size,
                    /*last_sequence=*/1);
                const std::string manifest_before = ReadBytes(ManifestPath(dir));
                const lsm::Status status = versions.LogAndApply(&edit, { reader });
                Check(status.IsCorruption() && status.ToString().find(
                        "SST last_sequence is below an on-disk record") != std::string::npos,
                    "case52 runtime LogAndApply rejects forged tag6 below on-disk records");
                Check(ReadBytes(ManifestPath(dir)) == manifest_before,
                    "case52 rejected sequence metadata is not appended to MANIFEST");
            }
            fs::remove_all(dir);
        }
    }

} // namespace

int main(int argc, char** argv) {
    // 可传 argv[1]=1..52 单跑某个 case；默认全跑。
    const int only = (argc > 1) ? std::atoi(argv[1]) : 0;
    struct Entry { int id; const char* name; void (*fn)(); };
    const Entry entries[] = {
        { 1, "case1 干净库与 JSON 往返", TestCleanAndJson },
        { 2, "case2 尾部半写修复全流程", TestTailRepair },
        { 3, "case3 中部损坏两模式拒开", TestMiddleCorruption },
        { 4, "case4 备份失败拒绝修复", TestBackupFailure },
        { 5, "case5 尾部半写三变体", TestTailVariants },
        { 6, "case6 零完整记录拒开", TestNoValidRecords },
        { 7, "case7 快照切换失败不丢已提交数据", TestSnapshotRenameFailureKeepsData },
        { 8, "case8 CURRENT 目录同步失败后 fail-closed", TestSnapshotDirectorySyncFailureRequiresReopen },
        { 9, "case9 MANIFEST Append 异常后 fail-closed", TestManifestAppendExceptionRequiresReopen },
        { 10, "case10 SuperVersion 安装失败后 fail-closed", TestSuperVersionInstallFailureAfterDurableFlushCommit },
        { 11, "case11 hazard slot 分配失败回退慢路径", TestSuperVersionHazardSlotAllocationFailureFallsBack },
        { 12, "case12 候选 Version 预提交分配失败可重试", TestVersionCandidatePreparationFailureIsRetryable },
        { 13, "case13 CURRENT SyncDir 抛异常后 fail-closed", TestSnapshotDirectorySyncExceptionRequiresReopen },
        { 14, "case14 MANIFEST Append 写入后异常 fail-closed", TestManifestAppendAfterWriteExceptionRequiresReopen },
        { 15, "case15 RCU Purge 准备失败保留旧视图", TestRcuPurgePreparationFailureRetainsViews },
        { 16, "case16 MANIFEST 非法层号拒绝恢复", TestInvalidManifestLevelsRejected },
        { 17, "case17 MANIFEST 超长字符串长度拒绝恢复", TestOversizedManifestStringLengthRejected },
        { 18, "case18 MANIFEST 序列号超过 56 位拒绝恢复", TestManifestLastSequenceOutsideInternalKeyDomainRejected },
        { 19, "case19 MANIFEST SST 身份/大小不匹配拒绝恢复", TestManifestSstIdentityAndSizeMustMatch },
        { 20, "case20 MANIFEST LastSequence 回退拒绝恢复", TestManifestHighWaterMarksCannotRegress },
        { 21, "case21 MANIFEST LogNumber 回退拒绝恢复", TestManifestHighWaterMarksCannotRegress },
        { 22, "case22 compaction 发布失败后旧读视图仍可用", TestCompactionSuperVersionInstallFailureKeepsOldReadersUsable },
        { 23, "case23 DeleteFile level 与 live SST 不匹配时拒绝恢复", TestManifestDeleteLevelMustMatchLiveSst },
        { 24, "case24 拒绝重复 tag 与空 VersionEdit 记录", TestManifestRejectsDuplicateAndEmptyVersionedEdits },
        { 25, "case25 拒绝重复 SST file identity 操作", TestManifestRejectsDuplicateSstIdentityOperations },
        { 26, "case26 拒绝 SST file number zero", TestManifestRejectsSstFileNumberZero },
        { 27, "case27 备份目录项未持久化时拒绝截断", TestBackupDirectorySyncFailure },
        { 28, "case28 MANIFEST 截断未 Sync 时拒绝恢复", TestManifestTailTruncateSyncFailure },
        { 29, "case29 MANIFEST SST 范围必须覆盖真实键", TestManifestSstRangeMustCoverActualKeys },
        { 30, "case30 运行期 Version 提交必须验证 SST 范围", TestRuntimeVersionCommitRejectsNarrowSstRange },
        { 31, "case31 MANIFEST internal-key 边界必须合法有序", TestManifestInternalKeyBoundariesValidated },
        { 32, "case32 空 key 与 Meta-only SST 范围兼容", TestManifestRangeValidEdgeCases },
        { 33, "case33 WAL MANIFEST 元数据标签编解码与损坏拒绝", TestWalManifestEditTagsRoundTripAndRejectMalformed },
        { 34, "case34 WAL MANIFEST 状态机、快照与恢复", TestWalMetadataStateMachineAndSnapshotRecovery },
        { 35, "case35 DB 拒绝缺失 MANIFEST 高水位 WAL 段", TestDbRejectsMissingManifestTrackedHighestWalSegment },
        { 36, "case36 WAL 孤儿编号推进全局文件号", TestOrphanWalGenerationAdvancesFileNumber },
        { 37, "case37 DB 拒绝 legacy cutoff 之后的未跟踪 WAL", TestDbRejectsUntrackedWalAboveLegacyCutoff },
        { 38, "case38 文件号预留触发快照不抢占调用方号码", TestFileNumberReservationSnapshotDoesNotConsumeAllocatedWalNumber },
        { 39, "case39 无 CURRENT 的 legacy WAL-only 目录仍恢复数据", TestLegacyWalOnlyDirectoryWithoutCurrentRecoversData },
        { 40, "case40 WAL Snapshot 事件仅允许出现在 MANIFEST 首记录", TestWalGenerationSnapshotOnlyAllowedInInitialManifestRecord },
        { 41, "case41 MANIFEST 首记录拒绝 WAL kCreate 增量事件", TestWalGenerationInitialRecordRejectsCreateTransition },
        { 42, "case42 WAL kCreate generation 不得低于 replay floor", TestWalGenerationCreateBelowReplayFloorIsRejected },
        { 43, "case43 LogNumber 推进必须同时 obsolete 低代际", TestWalReplayFloorAdvanceRequiresObsoleteTransition },
        { 44, "case44 WAL durable sequence 边界按重放顺序严格递增", TestWalDurableSequenceBoundariesFollowReplayOrder },
        { 45, "case45 不同封口段 durable boundary 回调可乱序提交", TestWalDurableBoundaryCallbacksMayCommitOutOfOrder },
        { 46, "case46 WAL 元数据在快照 CURRENT Rename 失败后保留", TestWalMetadataSurvivesSnapshotCurrentRenameFailure },
        { 47, "case47 WAL 元数据在快照 CURRENT SyncDir 失败后保留", TestWalMetadataSurvivesSnapshotCurrentSyncDirFailure },
        { 48, "case48 legacy 库显式迁移矩阵（拒开/只读/迁移/重开）", TestLegacyDatabaseExplicitMigrationMatrix },
        { 49, "case49 迁移 API 对已 tracking 库幂等", TestMigrationApiIdempotentOnTrackedDatabase },
        { 50, "case50 孤儿 MANIFEST 回收且备份保留", TestRecoverCleansOrphanManifestButKeepsBackup },
        { 51, "case51 拒绝删除不存在的 SST 文件号（回放+运行期）", TestDeleteNonexistentSstRejected },
        { 52, "case52 开库/提交期抽样序列号交叉校验（B16）", TestOpenTimeSequenceCrossCheck },
    };
    for (const auto& e : entries) {
        if (only != 0 && only != e.id) continue;
        Step(e.name);
        e.fn();
    }
    if (g_failures == 0) {
        std::printf("ALL MANIFEST RECOVERY TESTS PASSED\n");
        return 0;
    }
    std::printf("%d CHECK(S) FAILED\n", g_failures);
    return 1;
}
