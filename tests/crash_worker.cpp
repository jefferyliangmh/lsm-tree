// ============================================================================
// 文件: tests/crash_worker.cpp
// 模块: 崩溃注入子进程（lsm_crash_worker，生产化 A.5）
//
// 职责: 在独立进程里打开既有库、执行少量写入，并在指定 I/O 时点被"杀死"
//       （std::_Exit(3)，不跑析构/atexit——最接近掉电现场）。由驱动测试
//       tests/test_crash.cpp 以子进程方式拉起，崩溃后驱动重开库校验。
//
// 用法: lsm_crash_worker <db_dir> <mode> <side_file>
//   mode 取值（11 组合）:
 //     wal_partial / wal_after
 //     sst_partial / sst_after
 //     manifest_partial / manifest_after
 //     current_before / current_after
 //     seq_compact : compaction 提交时 memtable 仍有未刷盘键，崩溃后必须都能读回
 //     seq_rotate  : 异步轮转的 SyncDir 窗口内继续写入，崩溃后序号不得拒开、键不丢
 //   wal_budget_confirmed：CAS + 64KiB 用户态缓冲 + 预算同步，Put 返回后立即进程退出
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
//         1=参数/写库错误；2=打开库异常。
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"
#include "test_support.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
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