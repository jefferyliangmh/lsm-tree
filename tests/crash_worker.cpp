// ============================================================================
// 文件: tests/crash_worker.cpp
// 模块: 崩溃注入子进程（lsm_crash_worker，生产化 A.5）
//
// 职责: 在独立进程里打开既有库、执行少量写入，并在指定 I/O 时点被"杀死"
//       （std::_Exit(3)，不跑析构/atexit——最接近掉电现场）。由驱动测试
//       tests/test_crash.cpp 以子进程方式拉起，崩溃后驱动重开库校验。
//
// 用法: lsm_crash_worker <db_dir> <mode> <side_file>
//   mode 取值（20 组合；二次崩溃 double_crash 由驱动串联既有模式编排）:
 //     wal_partial / wal_after
 //     sst_partial / sst_after
 //     manifest_partial / manifest_after
 //     current_before / current_after
 //     seq_compact : compaction 提交时 memtable 仍有未刷盘键，崩溃后必须都能读回
 //     seq_rotate  : 异步轮转的 SyncDir 窗口内继续写入，崩溃后序号不得拒开、键不丢
 //   wal_budget_confirmed：CAS + 64KiB 用户态缓冲 + 预算同步，Put 返回后立即进程退出
 //   B17 新增（checkpoint/Reset/MANIFEST 修复/compaction 输出真实 kill）:
 //     checkpoint_tmp_partial / checkpoint_tmp_after : 检查点复制回退中途
 //       （tmp 内 .sst 复制写一半/全量未 Sync 被杀；tmp 残留 fail-closed）
 //     checkpoint_publish_before / checkpoint_publish_after : tmp→目标目录
 //       原子发布 rename 前/后被杀（前=无目标仅 tmp；后=完整检查点已可见）
 //     wal_reset_create_partial / wal_reset_create_after : 轮转新建 WAL 代际
 //       kCreate 记录写一半/全量未 Sync 被杀（空段文件已 SyncDir 持久化，
 //       恢复必须容忍未提交代际的孤儿空文件）
 //     manifest_repair_backup_partial / manifest_repair_backup_sync :
 //       kTruncateTail 修复窗口内 .corrupt-bak 备份写一半/备份 Sync 后被杀
 //       （原 MANIFEST 尚未截断，重试修复必须成功）
 //     compaction_output_partial : 前台 Compact 输出 SST 写一半被杀
 //       （未提交输出成孤儿，输入表仍在 Version，确认键零丢失）
//
// 确认协议（关键）: 每次 Put 返回 OK 后，立刻把键号追加进 side_file（库目录
//   之外）并 fflush——side_file 里的键 = "已向用户确认"的键。崩溃后驱动
//   重开库，要求这些键全部可见（sync_wal=true 时 WAL 已 fsync，0 丢失）。
//   正在写入、尚未确认的键允许丢失，但绝不允许"半条记录"污染恢复。
//
// 确定性布置:
//   - sync_wal=true：确认即持久化（校验口径的基础）。
//   - memtable_bytes=64MiB：写入不触发自动轮转，Flush 由本进程显式调用。
//   - file_number_reservation_size=1：每次取号都追加 MANIFEST 预留记录，
//     文件号与记录数完全确定（便于 current_* 模式精确装填重命名时点）。
//   - manifest_compaction_records=24：实测 bootstrap 后 3 条；第一次预热
//     Flush 后 12 条，第二次后 18 条；第三组 3 次 Put 与 Flush 后为 24 条。
//     不能用旧的 27/28 条推算，否则 Rename 故障不会触发。
//   - current_* 模式：在第三组 Put 之前装填 Rename 故障；阈值 24 使第三次
//     Flush 的最后一个 MANIFEST edit 触发快照切换，确保故障窗口已生效。
// 退出码: 3=按计划在注入点被杀（预期）；0=未命中计划正常跑完（驱动判失败）；
//         1=参数/写库错误；2=打开库异常；4=看门狗超时；
//         5=PL-D7 注入夹具断言失败（撕裂写字节变化断言/崩溃目标存在预检，
//           由 test_support.h CrashFixtureFail 终止——驱动归类 FIXTURE_FAIL）。
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"
#include "test_support.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>

namespace {

    // 功能: 生成与驱动测试一致的键/值编码（两侧独立实现同一格式）。
    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // Diagnostic helper: count complete framed records in the MANIFEST named
    // by CURRENT. Read-only; used to calibrate the crash matrix from observed counts.
    size_t CountCurrentManifestRecords(const std::string& db_dir) {
        std::ifstream current(db_dir + "/CURRENT", std::ios::binary);
        std::string manifest_name;
        if (!std::getline(current, manifest_name) || manifest_name.empty()) return 0;
        if (!manifest_name.empty() && manifest_name.back() == '\r')
            manifest_name.pop_back();
        std::ifstream manifest(db_dir + "/" + manifest_name, std::ios::binary);
        if (!manifest) return 0;
        const std::string bytes((std::istreambuf_iterator<char>(manifest)),
            std::istreambuf_iterator<char>());
        size_t offset = 0;
        size_t count = 0;
        while (bytes.size() - offset >= 2 * sizeof(uint32_t)) {
            uint32_t encoded_length = 0;
            std::memcpy(&encoded_length, bytes.data() + offset, sizeof(encoded_length));
            const uint32_t payload_length = encoded_length & 0x7fffffffU;
            const size_t header = 2 * sizeof(uint32_t);
            if (payload_length == 0 ||
                payload_length > bytes.size() - offset - header) break;
            offset += header + payload_length;
            ++count;
        }
        return count;
    }

    // 功能: 打开 side_file（追加模式）；失败返回 nullptr。
    std::FILE* OpenSide(const char* path) {
        std::FILE* f = std::fopen(path, "a");
        if (!f) std::fprintf(stderr, "[crash-worker] cannot open side file: %s\n", path);
        return f;
    }

    // 功能: 写一条键并在返回 OK 后立刻登记进 side_file（确认协议）。
    // 返回: Put 的 Status；失败时不登记（未确认）。
    lsm::Status PutConfirmed(lsm::DB& db, std::FILE* side, int i) {
        auto st = db.Put(Key(i), Val(i));
        if (st.ok()) {
            std::fprintf(side, "%d\n", i);
            std::fflush(side);   // 确认记录先于后续 I/O 到达 OS
        }
        return st;
    }

    // 守门文件系统：挡住第 N 个 SST 创建，或武装后的第一次 SyncDir。
    // 用来把 compaction / 轮转停在「数据已进 WAL、元数据尚未把水位抬过它」的窗口。
    struct GateState {
        std::mutex mu;
        std::condition_variable cv;
        int block_sst_from = 0;   // 0=不挡；第 N 个 .sst 的 NewWritableFile 等待放行
        int sst_creates = 0;
        bool sst_holding = false;
        bool release_sst = false;
        bool arm_sync = false;
        int armed_syncs = 0;
        bool sync_holding = false;
        bool release_sync = false;
        bool append_during_hold = false;
    };

    class GateWritable final : public lsm::WritableFile {
    public:
        GateWritable(std::unique_ptr<lsm::WritableFile> inner, GateState* gate)
            : inner_(std::move(inner)), gate_(gate) {}
        lsm::Status Append(const lsm::Slice& data) override {
            {
                std::lock_guard lk(gate_->mu);
                if (gate_->sync_holding) {
                    gate_->append_during_hold = true;
                    gate_->cv.notify_all();
                }
            }
            return inner_->Append(data);
        }
        lsm::Status AppendAt(const lsm::Slice& data, uint64_t offset) override {
            return inner_->AppendAt(data, offset);
        }
        lsm::Status Flush() override { return inner_->Flush(); }
        lsm::Status Sync() override { return inner_->Sync(); }
        void SetPreallocation(size_t bytes) override { inner_->SetPreallocation(bytes); }
        lsm::Status PrepareWrite(uint64_t offset, size_t len) override {
            return inner_->PrepareWrite(offset, len);
        }
        uint64_t Size() const override { return inner_->Size(); }
    private:
        std::unique_ptr<lsm::WritableFile> inner_;
        GateState* gate_;
    };

    class GateFs final : public lsm::FileSystem {
    public:
        GateFs(lsm::FileSystem* base, GateState* gate) : base_(base), gate_(gate) {}

        lsm::Status NewWritableFile(const std::string& path,
            std::unique_ptr<lsm::WritableFile>* result) override {
            if (path.size() >= 4 && path.compare(path.size() - 4, 4, ".sst") == 0) {
                std::unique_lock lk(gate_->mu);
                const int n = ++gate_->sst_creates;
                if (gate_->block_sst_from > 0 && n >= gate_->block_sst_from &&
                    !gate_->release_sst) {
                    gate_->sst_holding = true;
                    gate_->cv.notify_all();
                    gate_->cv.wait(lk, [&] { return gate_->release_sst; });
                }
            }
            return base_->NewWritableFile(path, result);
        }
        lsm::Status NewAppendableFile(const std::string& path,
            std::unique_ptr<lsm::WritableFile>* result) override {
            std::unique_ptr<lsm::WritableFile> raw;
            lsm::Status st = base_->NewAppendableFile(path, &raw);
            if (!st.ok()) return st;
            *result = std::make_unique<GateWritable>(std::move(raw), gate_);
            return lsm::Status::OK();
        }
        lsm::Status NewRandomAccessFile(const std::string& path,
            std::unique_ptr<lsm::RandomAccessFile>* result) override {
            return base_->NewRandomAccessFile(path, result);
        }
        lsm::Status FileExists(const std::string& path) override {
            return base_->FileExists(path);
        }
        lsm::Status GetFileSize(const std::string& path, uint64_t* size) override {
            return base_->GetFileSize(path, size);
        }
        lsm::Status DeleteFile(const std::string& path) override {
            return base_->DeleteFile(path);
        }
        lsm::Status TruncateFile(const std::string& path, uint64_t size) override {
            return base_->TruncateFile(path, size);
        }
        lsm::Status RenameFile(const std::string& src, const std::string& dst) override {
            return base_->RenameFile(src, dst);
        }
        lsm::Status CreateDirIfMissing(const std::string& path) override {
            return base_->CreateDirIfMissing(path);
        }
        lsm::Status GetChildren(const std::string& dir,
            std::vector<std::string>* result) override {
            return base_->GetChildren(dir, result);
        }
        lsm::Status SyncDir(const std::string& dir) override {
            {
                std::unique_lock lk(gate_->mu);
                if (gate_->arm_sync) {
                    const int n = ++gate_->armed_syncs;
                    if (n == 1 && !gate_->release_sync) {
                        gate_->sync_holding = true;
                        gate_->cv.notify_all();
                        gate_->cv.wait(lk, [&] { return gate_->release_sync; });
                    }
                }
            }
            return base_->SyncDir(dir);
        }
        lsm::Status LockFile(const std::string& path, void** handle) override {
            return base_->LockFile(path, handle);
        }
        lsm::Status UnlockFile(void* handle) override {
            return base_->UnlockFile(handle);
        }
        lsm::Status LinkFile(const std::string& src, const std::string& dst) override {
            return base_->LinkFile(src, dst);
        }

    private:
        lsm::FileSystem* base_;
        GateState* gate_;
    };

    void ArmWatchdog() {
        std::thread([] {
            std::this_thread::sleep_for(std::chrono::seconds(20));
            std::fprintf(stderr, "[crash-worker] watchdog timeout\n");
            std::_Exit(4);
        }).detach();
    }

    // compaction 不得把未刷盘序号写成 MANIFEST 水位。布置：L0 归并被挡在
    // 输出建文件处 → 再确认若干只存在于 WAL 的键 → 放行归并 → 立刻 _Exit。
    [[noreturn]] void RunSeqCompact(const std::string& db_dir, std::FILE* side) {
        ArmWatchdog();
        lsm::Options opt;
        opt.db_path = db_dir;
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.memtable_entries = 1000000;
        opt.level0_trigger = 1;
        opt.write_buffer_bytes = 0;
        opt.file_number_reservation_size = 64;
        GateState gate;
        gate.block_sst_from = 2;
        GateFs fs(lsm::FileSystem::Default(), &gate);
        test::ScopedFileSystemOverride override_fs(&fs);
        auto db = std::make_unique<lsm::DB>(opt);
        if (!PutConfirmed(*db, side, 0).ok() || !db->Flush().ok()) std::_Exit(1);
        {
            std::unique_lock lk(gate.mu);
            if (!gate.cv.wait_for(lk, std::chrono::seconds(10),
                    [&] { return gate.sst_holding; })) {
                std::fprintf(stderr, "[crash-worker] seq_compact: compaction did not block\n");
                std::_Exit(1);
            }
        }
        for (int i = 1; i <= 4; ++i)
            if (!PutConfirmed(*db, side, i).ok()) std::_Exit(1);
        {
            std::lock_guard lk(gate.mu);
            gate.release_sst = true;
        }
        gate.cv.notify_all();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (db->GetStats().compactions < 1) {
            if (std::chrono::steady_clock::now() > deadline) {
                std::fprintf(stderr, "[crash-worker] seq_compact: compaction did not commit\n");
                std::_Exit(1);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        std::fprintf(stderr, "[crash-worker] seq_compact arranged, exiting\n");
        std::_Exit(3);
    }

    // 异步轮转 SyncDir 期间的写入必须拿到更高的序号。布置：第一次轮转停在
    // SyncDir → 窗口内再写一键 → 放行 → 切换后再写一键（新 WAL）→ _Exit。
    [[noreturn]] void RunSeqRotate(const std::string& db_dir, std::FILE* side) {
        ArmWatchdog();
        lsm::Options opt;
        opt.db_path = db_dir;
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.memtable_entries = 2;
        opt.async_rotation_io = true;
        opt.write_buffer_bytes = 0;
        opt.level0_trigger = 1000;
        opt.file_number_reservation_size = 64;
        GateState gate;
        gate.block_sst_from = 1;   // 后台 flush 不得在退出前删掉旧 WAL
        GateFs fs(lsm::FileSystem::Default(), &gate);
        test::ScopedFileSystemOverride override_fs(&fs);
        auto db = std::make_unique<lsm::DB>(opt);
        if (!PutConfirmed(*db, side, 0).ok()) std::_Exit(1);
        {
            std::lock_guard lk(gate.mu);
            gate.arm_sync = true;
        }
        std::atomic<int> rotate_rc{ 0 };
        std::thread rotator([&] {
            if (!PutConfirmed(*db, side, 1).ok()) rotate_rc.store(1);
        });
        {
            std::unique_lock lk(gate.mu);
            if (!gate.cv.wait_for(lk, std::chrono::seconds(10),
                    [&] { return gate.sync_holding; })) {
                std::fprintf(stderr, "[crash-worker] seq_rotate: SyncDir did not block\n");
                std::_Exit(1);
            }
        }
        std::atomic<int> mid_rc{ 0 };
        std::thread mid([&] {
            if (!PutConfirmed(*db, side, 2).ok()) mid_rc.store(1);
        });
        {
            std::unique_lock lk(gate.mu);
            if (!gate.cv.wait_for(lk, std::chrono::seconds(10),
                    [&] { return gate.append_during_hold; })) {
                std::fprintf(stderr, "[crash-worker] seq_rotate: window write did not land\n");
                std::_Exit(1);
            }
        }
        {
            std::lock_guard lk(gate.mu);
            gate.release_sync = true;
        }
        gate.cv.notify_all();
        rotator.join();
        mid.join();
        if (rotate_rc.load() != 0 || mid_rc.load() != 0) std::_Exit(1);
        if (!PutConfirmed(*db, side, 3).ok()) std::_Exit(1);
        std::fprintf(stderr, "[crash-worker] seq_rotate arranged, exiting\n");
        std::_Exit(3);
    }

    // B17: 检查点专用替身——在 FaultInjectingFileSystem 之上强制 LinkFile
    // 失败，把 SST 物化压到基类通用 CopyFile 复制回退路径（读写原语可注入）。
    // Windows 平台 CopyFile 被覆盖为 CopyFileW 系统调用（不经注入器），
    // 因此复制中途注入点选 WAL 占位文件的 Sync（两平台都走注入器句柄）。
    class NoLinkFs final : public test::FaultInjectingFileSystem {
    public:
        NoLinkFs(lsm::FileSystem* base, std::shared_ptr<test::FaultPlan> plan)
            : test::FaultInjectingFileSystem(base, std::move(plan)) {}
        lsm::Status LinkFile(const std::string& src, const std::string& dst) override {
            (void)src; (void)dst;
            return lsm::Status::IOError("injected hard link unavailable (crash fixture)");
        }
    };

    // B17: checkpoint_tmp_partial / checkpoint_tmp_after——检查点构建中途。
    // 布置: 先确认 3 键（仍在活动 WAL/memtable），装填后 CreateCheckpoint：
    //   内部 Flush 把 3 键固化成 SST（未装填不受影响）；NoLinkFs 强制复制回退。
    //   POSIX 注入 tmp 内首个复制 Append——按 SnapshotForCheckpoint 的写入
    //   顺序，这是 MANIFEST 元数据整文件复制（先于 SST/WAL 物化），partial
    //   即 MANIFEST 复制撕裂写；Windows 的 CopyFileW 不经注入器——改由 tmp
    //   内 WAL 占位文件 Sync 命中（占位文件必然创建：Flush 后仍有活动空代际）。
    //   两平台同一契约语义：tmp 内物化未完成即被杀。
    // 崩溃现场: "<目标>.tmp" 残留半成品、目标目录不存在；主库不受影响。
    [[noreturn]] void RunCheckpointTmp(const std::string& db_dir, std::FILE* side,
        const std::string& mode, const std::string& checkpoint_dir) {
        ArmWatchdog();
        lsm::Options opt;
        opt.db_path = db_dir;
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 64;   // 检查点窗口内不追加预留记录
        opt.level0_trigger = 1000;               // 冻结期内不触发后台归并
        opt.write_buffer_bytes = 0;
        auto plan = std::make_shared<test::FaultPlan>();
        NoLinkFs fs(lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride override_fs(&fs);
        auto db = std::make_unique<lsm::DB>(opt);
        for (int i = 0; i < 3; ++i)
            if (!PutConfirmed(*db, side, i).ok()) std::_Exit(1);
        // 按平台选择唯一注入点（编译期分支，与 env_win/env_posix 是否覆盖
        // CopyFile 的事实一致）：POSIX = tmp 内首个复制 Append（MANIFEST
        // 元数据复制）；Windows = tmp 内 WAL 占位文件 Sync。
#ifdef _WIN32
        plan->Arm(test::FaultPoint::kSync, checkpoint_dir + ".tmp/WAL-",
            mode == "checkpoint_tmp_partial" ? test::FaultAction::kKillBefore
                                             : test::FaultAction::kKillAfter);
#else
        plan->Arm(test::FaultPoint::kAppend, checkpoint_dir + ".tmp/",
            mode == "checkpoint_tmp_partial" ? test::FaultAction::kKillPartial
                                             : test::FaultAction::kKillAfter);
#endif
        // 注意: Windows 的 partial 语义退化为占位 Sync 前被杀（占位文件已创建
        // 未 Sync）——tmp 半成品的契约（fail-closed 残留）完全一致；POSIX 保持
        // 真正的复制撕裂写。头注释已如实标注平台差异。
        const lsm::Status cp = db->CreateCheckpoint(checkpoint_dir);
        std::fprintf(stderr,
            "[crash-worker] checkpoint tmp injection missed: cp=%s armed=%d\n",
            cp.ToString().c_str(), plan->IsArmed() ? 1 : 0);
        std::_Exit(0);
    }

    // B17: checkpoint_publish_before / checkpoint_publish_after——原子发布点。
    // 布置: 确认 3 键 + 显式 Flush（检查点内部 Flush 成空操作，无额外 I/O），
    // 装填 kRenameFile 且路径子串含目标目录名（tmp→dir 的发布 rename 是唯一
    // 以目标目录为 dst 的重命名；SnapshotForCheckpoint 内部的 CURRENT.tmp→
    // CURRENT 不含目标目录名，不会误命中）。
    [[noreturn]] void RunCheckpointPublish(const std::string& db_dir, std::FILE* side,
        const std::string& mode, const std::string& checkpoint_dir) {
        ArmWatchdog();
        lsm::Options opt;
        opt.db_path = db_dir;
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 64;
        opt.level0_trigger = 1000;
        opt.write_buffer_bytes = 0;
        auto db = std::make_unique<lsm::DB>(opt);
        for (int i = 0; i < 3; ++i)
            if (!PutConfirmed(*db, side, i).ok()) std::_Exit(1);
        if (!db->Flush().ok()) std::_Exit(1);
        auto plan = std::make_shared<test::FaultPlan>();
        // 发布 rename 的匹配串是 "src -> dst"；用 ".tmp -> <checkpoint_dir>"
        // 精确锚定发布点（排除 CURRENT.tmp -> CURRENT）。
        const std::string publish_match =
            checkpoint_dir + ".tmp -> " + checkpoint_dir;
        plan->Arm(test::FaultPoint::kRenameFile, publish_match,
            mode == "checkpoint_publish_before" ? test::FaultAction::kKillBefore
                                                : test::FaultAction::kKillAfter);
        test::ScopedFileSystemOverride override_fs(
            new test::FaultInjectingFileSystem(lsm::FileSystem::Default(), plan));
        const lsm::Status cp = db->CreateCheckpoint(checkpoint_dir);
        std::fprintf(stderr,
            "[crash-worker] checkpoint publish injection missed: cp=%s armed=%d\n",
            cp.ToString().c_str(), plan->IsArmed() ? 1 : 0);
        std::_Exit(0);
    }

    // B17: wal_reset_create_partial / wal_reset_create_after——事务化 Reset
    // 的 kCreate 提交窗口。布置: 确认 3 键后装填 MANIFEST Append（跳过
    // 取号预留记录 1 条，命中 generation kCreate 记录），Flush 触发
    // RotateMemtable → CreateTrackedWalGeneration：空段 0 已 Sync+SyncDir
    // 持久化，kCreate 记录写一半/全量未 Sync 时被杀。
    // 崩溃现场: 目录里有一个 MANIFEST 未声明的空 WAL 代际文件——恢复必须
    // 容忍剔除（db.cpp 未提交空代际分支），确认键零丢失。
    [[noreturn]] void RunWalResetCreate(const std::string& db_dir, std::FILE* side,
        const std::string& mode) {
        ArmWatchdog();
        lsm::Options opt;
        opt.db_path = db_dir;
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 1;   // 取号即追加预留记录（确定性）
        opt.write_buffer_bytes = 0;
        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride override_fs(&injected);
        auto db = std::make_unique<lsm::DB>(opt);
        for (int i = 0; i < 3; ++i)
            if (!PutConfirmed(*db, side, i).ok()) std::_Exit(1);
        // Flush 的 MANIFEST 追加序列: ①取号预留（reservation=1）②kCreate。
        // 跳过第 1 条命中第 2 条。manifest_compaction_records 用库默认 1024，
        // 本模式仅 ~12 条记录不会触发快照切换干扰。
        plan->ArmAfter(test::FaultPoint::kAppend, "MANIFEST-", 1,
            mode == "wal_reset_create_partial" ? test::FaultAction::kKillPartial
                                               : test::FaultAction::kKillAfter);
        const lsm::Status flush_status = db->Flush();
        std::fprintf(stderr,
            "[crash-worker] wal reset create injection missed: flush=%s armed=%d remaining_skips=%zu\n",
            flush_status.ToString().c_str(), plan->IsArmed() ? 1 : 0,
            plan->RemainingSkipsForTesting());
        std::_Exit(0);
    }

    // B17: manifest_repair_backup_partial / manifest_repair_backup_sync——
    // kTruncateTail 修复窗口。两阶段: 第一阶段用与 manifest_partial 相同的
    // 装填把 MANIFEST 尾部写成半记录后退出（复用 exit 3 语义由驱动第一次
    // 拉起完成）；本函数是第二阶段——驱动以 kTruncateTail 重开，备份
    // .corrupt-bak 的 Append/Sync 命中崩溃动作。原 MANIFEST 尚未截断，
    // 重试修复必须成功（备份失败宁可拒开也不丢取证材料的契约）。
    // 参数 stage2=true 时直接进入修复窗口装填。
    [[noreturn]] void RunManifestRepair(const std::string& db_dir, std::FILE* side,
        const std::string& mode) {
        ArmWatchdog();
        lsm::Options opt;
        opt.db_path = db_dir;
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 1;
        opt.write_buffer_bytes = 0;
        opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kTruncateTail;
        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride override_fs(&injected);
        // 第一阶段: 制造尾部半写（与 manifest_partial 完全同构）。
        {
            lsm::DB db(opt);
            for (int i = 0; i < 3; ++i)
                if (!PutConfirmed(db, side, i).ok()) std::_Exit(1);
            plan->ArmAfter(test::FaultPoint::kAppend, "MANIFEST-", 2,
                test::FaultAction::kKillPartial);
            const lsm::Status flush_status = db.Flush();
            std::fprintf(stderr,
                "[crash-worker] manifest repair stage1 missed: flush=%s armed=%d\n",
                flush_status.ToString().c_str(), plan->IsArmed() ? 1 : 0);
            std::_Exit(0);
        }
    }

    // B17: manifest_repair 第二阶段入口（驱动第二次拉起，mode 后缀 _stage2）。
    // 库已带尾部半写；kTruncateTail 重开进入修复：备份 Append 写一半
    // （partial）或备份 Sync 完成后（sync）被杀。原 MANIFEST 未截断。
    [[noreturn]] void RunManifestRepairStage2(const std::string& db_dir,
        const std::string& mode) {
        ArmWatchdog();
        lsm::Options opt;
        opt.db_path = db_dir;
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 1;
        opt.write_buffer_bytes = 0;
        opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kTruncateTail;
        auto plan = std::make_shared<test::FaultPlan>();
        // 装填必须先于开库：修复发生在 Recover 内。备份文件名含
        // ".corrupt-bak"，与 MANIFEST- 前缀区分（主 MANIFEST 的 Append
        // 不会被误命中——修复窗口内主文件只有 TruncateFile/重新 Sync）。
        if (mode == "manifest_repair_backup_partial") {
            plan->Arm(test::FaultPoint::kAppend, ".corrupt-bak",
                test::FaultAction::kKillPartial);
        } else {
            plan->Arm(test::FaultPoint::kSync, ".corrupt-bak",
                test::FaultAction::kKillAfter);
        }
        test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride override_fs(&injected);
        try {
            lsm::DB db(opt);   // 预期在修复窗口内被杀，不会返回
            std::fprintf(stderr,
                "[crash-worker] manifest repair stage2 missed: opened armed=%d\n",
                plan->IsArmed() ? 1 : 0);
            std::_Exit(0);
        } catch (const std::exception& e) {
            std::fprintf(stderr,
                "[crash-worker] manifest repair stage2 open failed: %s\n", e.what());
            std::_Exit(2);
        }
    }

    // B17: compaction_output_partial——前台归并输出中途真实 kill。
    // 布置: 两批各 3 键分别 Flush 成两张 L0 表，level0_trigger=2——第二次
    // Flush 后后台归并条件已满足，但装填与前台 Compact() 紧随其后（后台
    // 调度尚未运行；即便后台先跑，注入同样命中其输出建表，契约一致）。
    // 装填 .sst AppendAt partial 后前台 Compact() 排空：归并输出建表首个
    // 块写一半被杀。输出未提交成孤儿，输入表仍在 Version。
    // 注意: trigger 不能设大（如 1000）——PickCompaction 只在 L0 文件数
    // 达阈值时选任务，前台 drain 会因无任务直接返回 OK（注入未命中）。
    [[noreturn]] void RunCompactionOutputPartial(const std::string& db_dir,
        std::FILE* side) {
        ArmWatchdog();
        lsm::Options opt;
        opt.db_path = db_dir;
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 64;
        opt.level0_trigger = 2;
        opt.write_buffer_bytes = 0;
        auto db = std::make_unique<lsm::DB>(opt);
        for (int i = 0; i < 3; ++i)
            if (!PutConfirmed(*db, side, i).ok()) std::_Exit(1);
        if (!db->Flush().ok()) std::_Exit(1);
        // 装填必须先于第二张 L0 落盘：trigger=2 时第二次 Flush 会立刻唤醒
        // 后台归并，装填晚于它就永远赶不上（实测后台先跑完、前台无任务）。
        // 文件号推导（reservation=64，取号不追加预留记录）：bootstrap
        // MANIFEST-1/WAL-2 → flush1 轮转 WAL-3+SST-4 → flush2 轮转 WAL-5+
        // SST-6 → 归并输出 SST-7。子串 "/7.sst" 只命中归并输出建表，
        // flush 的 4.sst/6.sst 与 WAL 均不匹配；后台或前台谁先建 7.sst
        // 都在首块写一半时被杀，无竞态。
        auto plan = std::make_shared<test::FaultPlan>();
        plan->Arm(test::FaultPoint::kAppendAt, "/7.sst", test::FaultAction::kKillPartial);
        test::ScopedFileSystemOverride override_fs(
            new test::FaultInjectingFileSystem(lsm::FileSystem::Default(), plan));
        for (int i = 3; i < 6; ++i)
            if (!PutConfirmed(*db, side, i).ok()) std::_Exit(1);
        if (!db->Flush().ok()) std::_Exit(1);
        const lsm::Status compact_status = db->Compact();
        std::fprintf(stderr,
            "[crash-worker] compaction output injection missed: compact=%s armed=%d\n",
            compact_status.ToString().c_str(), plan->IsArmed() ? 1 : 0);
        std::_Exit(0);
    }

}  // namespace

int main(int argc, char** argv) {
    if (argc != 4) {
        std::fprintf(stderr,
            "usage: lsm_crash_worker <db_dir> <mode> <side_file>\n");
        return 1;
    }
    const std::string db_dir = argv[1];
    const std::string mode = argv[2];
    const char* side_path = argv[3];

    lsm::Options opt;
    opt.db_path = db_dir;
    opt.sync_wal = true;                       // 确认即持久化
    opt.wal_sync_interval_us = 0;              // 普通崩溃矩阵使用严格每批 fsync
    opt.memtable_bytes = 64ull * 1024 * 1024;  // 不自动轮转
    opt.file_number_reservation_size = 1;      // 取号即追加预留记录（确定性）
    opt.manifest_compaction_records = 24;      // Observed: after two warm-up Flushes the MANIFEST has 18 records; the third 3-Put batch plus Flush advances it to 24.
    opt.manifest_compaction_bytes = 0;         // 关闭字节维度（只用条数）
    // 关写缓冲：崩溃注入点（SST AppendAt / WAL Append）需精确命中底层
    // 系统调用；库默认 64KiB 缓冲会聚合小写、偏移注入时点，子进程不被杀。
    opt.write_buffer_bytes = 0;

    std::FILE* side = OpenSide(side_path);
    if (!side) return 1;

    try {
        if (mode == "wal_budget_confirmed") {
            // 回归：预算模式下 Put 返回意味着 WAL 至少已从用户态缓冲排入内核，
            // 因此单纯进程崩溃（不执行析构、不等待后台 fsync）不得丢失确认写。
            // 保留默认 CAS leader，并明确启用 64KiB BufferedWritableFile。
            opt.wal_cas = true;
            opt.wal_sync_interval_us = 60'000'000; // 60s，确保后台时间预算不会先到期
            opt.wal_bytes_per_sync = 0;
            opt.write_buffer_bytes = 64 * 1024;
            lsm::DB budget_db(opt);
            if (!PutConfirmed(budget_db, side, 0).ok()) return 1;
            std::fprintf(stderr,
                "[crash-worker] wal_budget_confirmed: Put returned OK; immediate _Exit\n");
            std::_Exit(3); // 不析构 DB，不 Flush，不等待后台线程
        }

        if (mode == "wal_partial" || mode == "wal_after") {
            // 时点①: WAL 追加中途.★装填必须先于开库：WAL 写句柄在 DB 构造
            // 时创建并长期持有，开库后再替换默认文件系统包不到既有句柄。
            // 空库开库路径对 ".log" 只有 NewAppendableFile/Read（均非 kAppend），
            // 不会提前消耗注入点；首个 Put 的组提交 Append 即命中。
            // 本模式无已确认键（首键写到一半被杀）——驱动校验空确认清单下
            // 库仍可打开、无撕裂值、可续写。
            auto plan = std::make_shared<test::FaultPlan>();
            plan->Arm(test::FaultPoint::kAppend, ".log",
                mode == "wal_partial" ? test::FaultAction::kKillPartial
                                      : test::FaultAction::kKillAfter);
            test::ScopedFileSystemOverride override_fs(
                new test::FaultInjectingFileSystem(lsm::FileSystem::Default(), plan));
            lsm::DB wal_db(opt);          // 句柄在此被注入器包装
            (void)wal_db.Put(Key(0), Val(0));   // 预期在此被杀，不会返回
            std::fprintf(stderr, "[crash-worker] wal injection missed\n");
            return 0;
        }

        if (mode == "seq_compact") RunSeqCompact(db_dir, side);
        if (mode == "seq_rotate") RunSeqRotate(db_dir, side);

        // B17: 检查点 / WAL Reset kCreate / MANIFEST 修复 / 前台归并输出。
        // 各函数自带 Options 与 DB 构造（注入器必须先于开库），不走下方
        // 通用 `lsm::DB db(opt)` 路径。checkpoint 目录与库目录同父同卷，
        // 保证发布 rename 是同一文件系统内的原子操作。
        if (mode == "checkpoint_tmp_partial" || mode == "checkpoint_tmp_after" ||
            mode == "checkpoint_publish_before" || mode == "checkpoint_publish_after") {
            const std::string checkpoint_dir = db_dir + "-ckpt";
            if (mode == "checkpoint_tmp_partial" || mode == "checkpoint_tmp_after")
                RunCheckpointTmp(db_dir, side, mode, checkpoint_dir);
            RunCheckpointPublish(db_dir, side, mode, checkpoint_dir);
        }
        if (mode == "wal_reset_create_partial" || mode == "wal_reset_create_after")
            RunWalResetCreate(db_dir, side, mode);
        if (mode == "manifest_repair_backup_partial" || mode == "manifest_repair_backup_sync")
            RunManifestRepair(db_dir, side, mode);
        // 阶段二由驱动第二次拉起：mode 带 _stage2 后缀，库内已有尾部半写。
        if (mode == "manifest_repair_backup_partial_stage2")
            RunManifestRepairStage2(db_dir, "manifest_repair_backup_partial");
        if (mode == "manifest_repair_backup_sync_stage2")
            RunManifestRepairStage2(db_dir, "manifest_repair_backup_sync");
        if (mode == "compaction_output_partial")
            RunCompactionOutputPartial(db_dir, side);

        if (mode == "manifest_partial" || mode == "manifest_after") {
            // MANIFEST Append is a handle-level operation: VersionSet keeps its
            // appendable handle from construction onward. Install the wrapper
            // before DB construction, but arm only after the three confirmed
            // writes so bootstrap and their durable-boundary edits are not hit.
            auto plan = std::make_shared<test::FaultPlan>();
            test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);
            lsm::DB db(opt);
            for (int i = 0; i < 3; ++i)
                if (!PutConfirmed(db, side, i).ok()) return 1;
            plan->ArmAfter(test::FaultPoint::kAppend, "MANIFEST-", 2,
                mode == "manifest_partial" ? test::FaultAction::kKillPartial
                                           : test::FaultAction::kKillAfter);
            const lsm::Status flush_status = db.Flush();
            std::fprintf(stderr,
                "[crash-worker] manifest injection missed: flush=%s armed=%d remaining_skips=%zu\n",
                flush_status.ToString().c_str(), plan->IsArmed() ? 1 : 0,
                plan->RemainingSkipsForTesting());
            return 0;
        }

        // 其余三组时点：先正常开库（WAL 句柄无需注入），确认若干键后再装填。
        // SST 句柄在 Flush 建表时新建、MANIFEST/CURRENT 的文件级操作每次
        // 动态取默认文件系统——装填晚于开库也能命中（与 WAL 的本质差异）。
        lsm::DB db(opt);

        if (mode == "sst_partial" || mode == "sst_after") {
            // 时点②: SST 构建中途。确认 3 键后 Flush——建表的首个块
            // AppendAt 命中崩溃动作；SST 未提交元数据，崩溃后成孤儿。
            for (int i = 0; i < 3; ++i)
                if (!PutConfirmed(db, side, i).ok()) return 1;
            auto plan = std::make_shared<test::FaultPlan>();
            plan->Arm(test::FaultPoint::kAppendAt, ".sst",
                mode == "sst_partial" ? test::FaultAction::kKillPartial
                                      : test::FaultAction::kKillAfter);
            test::ScopedFileSystemOverride override_fs(
                new test::FaultInjectingFileSystem(lsm::FileSystem::Default(), plan));
            (void)db.Flush();             // 预期在建表中途被杀
            std::fprintf(stderr, "[crash-worker] sst injection missed\n");
            return 0;
        }

        if (mode == "current_before" || mode == "current_after") {
            // 时点④: CURRENT 原子切换前/后。MANIFEST 阈值为 24（与
            // test_crash.cpp 驱动及本文件 Options 一致）；tracked WAL 协议下
            // bootstrap、每条确认写的 durable-boundary、每次 Flush 的文件号/
            // generation/SST edit 都会影响记录数。两次预热后，第三次 Flush
            // 必须实际触发 CURRENT 切换；驱动会检查子进程 exit=3，未命中即失败。
            for (int i = 0; i < 6; ++i)
                if (!PutConfirmed(db, side, i).ok()) return 1;
            if (!db.Flush().ok()) return 1;   // 预热①
            std::fprintf(stderr, "[crash-worker] current warmup1 manifest_records=%zu\n",
                CountCurrentManifestRecords(db_dir));
            for (int i = 6; i < 9; ++i)
                if (!PutConfirmed(db, side, i).ok()) return 1;
            if (!db.Flush().ok()) return 1;   // 预热②
            std::fprintf(stderr, "[crash-worker] current warmup2 manifest_records=%zu\n",
                CountCurrentManifestRecords(db_dir));
            auto plan = std::make_shared<test::FaultPlan>();
            plan->Arm(test::FaultPoint::kRenameFile, "CURRENT",
                mode == "current_before" ? test::FaultAction::kKillBefore
                                         : test::FaultAction::kKillAfter);
            test::ScopedFileSystemOverride override_fs(
                new test::FaultInjectingFileSystem(lsm::FileSystem::Default(), plan));
            for (int i = 9; i < 12; ++i)
                if (!PutConfirmed(db, side, i).ok()) return 1;
            const lsm::Status flush_status = db.Flush(); // 预期在 CURRENT 切换前/后被杀
            std::fprintf(stderr,
                "[crash-worker] current injection missed: flush=%s armed=%d manifest_records=%zu\n",
                flush_status.ToString().c_str(), plan->IsArmed() ? 1 : 0,
                CountCurrentManifestRecords(db_dir));
            return 0;
        }

        std::fprintf(stderr, "[crash-worker] unknown mode: %s\n", mode.c_str());
        return 1;
    }
    catch (const std::exception& e) {
        std::fprintf(stderr, "[crash-worker] open/write failed: %s\n", e.what());
        return 2;
    }
}