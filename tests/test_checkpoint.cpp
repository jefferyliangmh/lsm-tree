// ============================================================================
// 文件: tests/test_checkpoint.cpp
// 模块: 检查点专项验证（lsm_checkpoint_test，生产化 B.4）
//
// 契约（DB::CreateCheckpoint）:
//   ① 一致性点 = 关闭写入准入、排空在途写者后完成 Flush——先前已确认写入
//      固化进检查点；创建期间新写入等待，完成后恢复；② 检查点是自足的完整库目录
//      （SST+MANIFEST+CURRENT+全部 MANIFEST-published 空 WAL 段），可独立打开；③ SST 优先硬链接（共享底层
//      数据），主库删除/归并/重启孤儿清理不影响检查点可读；硬链接不可用
//      时回退全量复制；④ 目标目录必须为空且不得等于主库目录；⑤ 只读实例
//      与 commit 不确定态拒绝创建；⑥ 失败 best-effort 清理已建文件。
//
// 各 case 守护点:
//   case1: 基础——检查点只读打开全键一致；主库续写后检查点不见新键。
//   case2: 创建期间写者等待 checkpoint gate，解闸后写入不报错，检查点内容自足可读。
//   case3: 主库改写+Flush+Compact 后检查点仍读旧值；硬链接计数 >= 2。
//   case4: 非空目录/同主库目录/空路径拒绝（含「本目录/..」别名规范化比较）。
//   case5: 检查点独立读写打开→续写→重开校验（完整功能库）。
//   case6: 检查点放主库子目录→主库重开触发孤儿清理→检查点完好可读。
//   case7: 空库检查点可创建可打开；只读实例创建返回 IOError。
//   case8: 复制回退（替身 LinkFile 恒失败）+ 检查点上取快照读旧值。
//   case9: SnapshotForCheckpoint 写 MANIFEST 时 Append 抛异常——CreateCheckpoint
//          返回 IOError，清理本次创建的半成品文件；注入解除后同目录可重试成功。
//   case10: 预算模式预建段 1..8 后创建检查点，所有 MANIFEST-published 段均须存在并可重开。
//   case11: 两个线程同时 CreateCheckpoint，验证 gate 串行化且两份快照均可独立打开。
//   case12: 两个线程争用同一目标目录，恰有一个成功，另一个拒绝已完成的非空目录。
//   case13: 嵌套检查点目录的父目录 SyncDir 失败时，CreateCheckpoint 必须报错；
//           不得把仅同步了检查点内部文件的结果报告为成功，故障解除后可重试。
//   case14: 最终 checkpoint 目录 SyncDir 失败，清理文件并再次 SyncDir；主库可继续写，
//           同一目标目录可重试并独立打开，验证失败清理的目录项持久化。
// 注意事项: 可传 argv[1]=1..14 单跑某个 case；默认全跑。注入文件系统用 RAII
//           恢复，且应在 DB 打开前安装以覆盖其长生命周期文件句柄。
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"
#include "lsm/snapshot.h"
#include "lsm/write_batch.h"
#include "test_support.h"

#include <algorithm>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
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

    // 功能: 打印阶段进度标记。
    void Step(const char* what) {
        std::printf("[ .... ] %s\n", what);
        std::fflush(stdout);
    }

    // 功能: 测试数据根目录；LSM_TEST_DB_ROOT 优先（原生文件系统）。
    fs::path Root() {
        const char* configured = std::getenv("LSM_TEST_DB_ROOT");
        fs::path root = configured ? fs::path(configured)
            : fs::temp_directory_path() / "lsm_checkpoint_tests";
        fs::create_directories(root);
        return root;
    }

    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // 功能: 生成指向 dir 的常规选项（大 memtable，避免测试期自动轮转）。
    lsm::Options OptFor(const fs::path& dir) {
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        return opt;
    }

    // 功能: 建一个已 Flush 的干净库（N 个键进 SST）。
    void MakeFlushedDb(const fs::path& dir, int n) {
        lsm::DB db(OptFor(dir));
        for (int i = 0; i < n; ++i) db.Put(Key(i), Val(i));
        auto st = db.Flush();
        Check(st.ok(), "建库 Flush 成功");
    }

    // 功能: 校验前 n 个键全部可读且值正确。
    void CheckKeys(lsm::DB& db, int n, const char* what) {
        std::string got;
        bool ok = true;
        for (int i = 0; i < n; ++i) {
            auto st = db.Get(Key(i), &got);
            if (!st.ok() || got != Val(i)) { ok = false; break; }
        }
        Check(ok, what);
    }

    // 功能: 校验指定键读到期望值（检查点旧时刻值守护）。
    void CheckKeyVal(lsm::DB& db, const std::string& key,
        const std::string& want, const char* what) {
        std::string got;
        auto st = db.Get(key, &got);
        Check(st.ok() && got == want, what);
    }

    // 功能: 统计目录内纯数字 .sst 文件数（与主库孤儿清理同口径）。
    int CountSst(const fs::path& dir) {
        int n = 0;
        for (const auto& e : fs::directory_iterator(dir)) {
            if (!e.is_regular_file()) continue;
            const std::string name = e.path().filename().generic_string();
            if (name.size() <= 4 || name.compare(name.size() - 4, 4, ".sst") != 0)
                continue;
            const std::string stem = name.substr(0, name.size() - 4);
            bool digits = !stem.empty();
            for (char c : stem) if (c < '0' || c > '9') { digits = false; break; }
            if (digits) ++n;
        }
        return n;
    }

    // ------------------------------------------------------------------------
    // case1: 基础——检查点独立只读打开全键一致；主库续写不影响检查点。
    // ------------------------------------------------------------------------
    void Case1() {
        Step("case1: 基础检查点与独立打开");
        const fs::path dir = Root() / "case1";
        const fs::path ckpt = Root() / "case1_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        MakeFlushedDb(dir, 100);

        auto writer = std::make_unique<lsm::DB>(OptFor(dir));
        Check(writer->CreateCheckpoint(ckpt.generic_string()).ok(),
            "case1 CreateCheckpoint 成功");
        Check(fs::exists(ckpt / "CURRENT"), "case1 检查点含 CURRENT");
        Check(CountSst(ckpt) >= 1, "case1 检查点含 SST");

        auto ro = lsm::DB::OpenReadOnly(OptFor(ckpt));
        Check(ro != nullptr, "case1 检查点只读打开成功");
        CheckKeys(*ro, 100, "case1 检查点全键一致");

        // 主库续写新键并固化；检查点不得看见。
        Check(writer->Put(Key(100), Val(100)).ok(), "case1 主库续写");
        Check(writer->Flush().ok(), "case1 主库 Flush");
        std::string got;
        Check(ro->Get(Key(100), &got).IsNotFound(), "case1 检查点不见续写键");
        ro.reset();
        writer.reset();
    }

    // ------------------------------------------------------------------------
    // case2: 创建期间写者在 checkpoint gate 处等待，解闸后恢复写入。
    // ------------------------------------------------------------------------
    void Case2() {
        Step("case2: 创建期间持续写入");
        const fs::path dir = Root() / "case2";
        const fs::path ckpt = Root() / "case2_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        MakeFlushedDb(dir, 50);

        auto db = std::make_unique<lsm::DB>(OptFor(dir));
        std::atomic<bool> stop{ false };
        std::atomic<int> write_errors{ 0 };
        std::atomic<int> written{ 0 };
        // 后台写者: 连续写新键直到主线程叫停；checkpoint gate 期间允许等待，任何 IOError 计数。
        std::thread writer([&] {
            int i = 1000;
            while (!stop.load(std::memory_order_acquire)) {
                auto st = db->Put(Key(i), Val(i));
                if (!st.ok()) write_errors.fetch_add(1, std::memory_order_relaxed);
                else written.fetch_add(1, std::memory_order_relaxed);
                ++i;
            }
        });
        // 等写线程确实开始写入再创建检查点：否则小库检查点极快完成，
        // 写线程可能尚未被调度，written==0 是时序产物而非 gate 行为。
        while (written.load(std::memory_order_acquire) == 0)
            std::this_thread::yield();
        auto st = db->CreateCheckpoint(ckpt.generic_string());
        stop.store(true, std::memory_order_release);
        writer.join();
        Check(st.ok(), "case2 有写者在运行时 CreateCheckpoint 成功");
        Check(write_errors.load() == 0, "case2 创建期间写入零错误");
        Check(written.load() > 0, "case2 checkpoint gate 启动前确有写入发生");

        // 检查点自足: 基础 50 键必在（Flush 一致性点之前已固化）。
        auto ro = lsm::DB::OpenReadOnly(OptFor(ckpt));
        CheckKeys(*ro, 50, "case2 检查点基础键完整");
        ro.reset();
        db.reset();
    }

    // ------------------------------------------------------------------------
    // case3: 主库改写+归并后检查点仍读旧值；硬链接共享底层数据实证。
    // ------------------------------------------------------------------------
    void Case3() {
        Step("case3: 主库归并后检查点不受影响");
        const fs::path dir = Root() / "case3";
        const fs::path ckpt = Root() / "case3_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        MakeFlushedDb(dir, 60);

        auto db = std::make_unique<lsm::DB>(OptFor(dir));
        Check(db->CreateCheckpoint(ckpt.generic_string()).ok(),
            "case3 CreateCheckpoint 成功");

        // 硬链接实证: 检查点内任一 SST 的链接计数 >= 2（主库+检查点）。
        // 复制回退路径（替身/不支持硬链接的平台）计数 == 1，跳过该断言。
        bool saw_hardlink = false;
        for (const auto& e : fs::directory_iterator(ckpt)) {
            const std::string name = e.path().filename().generic_string();
            if (name.size() > 4 && name.compare(name.size() - 4, 4, ".sst") == 0) {
                std::error_code ec;
                auto cnt = fs::hard_link_count(e.path(), ec);
                if (!ec && cnt >= 2) saw_hardlink = true;
            }
        }
        if (saw_hardlink)
            Check(true, "case3 硬链接计数 >= 2（共享底层数据）");
        else
            Step("case3 硬链接不可用（复制回退），跳过链接计数断言");

        // 主库改写全部键值 + 删掉一半 + Flush + Compact（触发输入 SST 删除）。
        for (int i = 0; i < 60; ++i) db->Put(Key(i), "new-" + Val(i));
        for (int i = 0; i < 30; ++i) db->Delete(Key(i));
        Check(db->Flush().ok(), "case3 主库 Flush");
        Check(db->Compact().ok(), "case3 主库 Compact");

        // 检查点仍读创建时刻的旧值（含已被主库删除的键）。
        auto ro = lsm::DB::OpenReadOnly(OptFor(ckpt));
        CheckKeys(*ro, 60, "case3 检查点旧值完整（含主库已删键）");
        ro.reset();
        db.reset();

        // 主库重开（Recover 孤儿清理）后检查点仍完好。
        {
            lsm::DB reopen(OptFor(dir));
            std::string got;
            Check(reopen.Get(Key(40), &got).ok() && got == "new-" + Val(40),
                "case3 主库重开读新值");
        }
        auto ro2 = lsm::DB::OpenReadOnly(OptFor(ckpt));
        CheckKeys(*ro2, 60, "case3 主库重开后检查点仍完整");
        ro2.reset();
    }

    // ------------------------------------------------------------------------
    // case4: 拒绝路径——非空目录/同主库目录（含别名）/空路径。
    // ------------------------------------------------------------------------
    void Case4() {
        Step("case4: 非法目标拒绝");
        const fs::path dir = Root() / "case4";
        const fs::path ckpt = Root() / "case4_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        MakeFlushedDb(dir, 10);

        lsm::DB db(OptFor(dir));
        // 非空目录: 预置一个无关文件。
        fs::create_directories(ckpt);
        { std::ofstream(ckpt / "occupied.txt") << "x"; }
        auto st = db.CreateCheckpoint(ckpt.generic_string());
        Check(!st.ok(), "case4 非空目录拒绝");
        Check(fs::exists(ckpt / "occupied.txt"), "case4 拒绝时不动既有文件");

        // 同主库目录（直接路径与「本目录/..」别名都要被规范化比较拦住；
        // weakly_canonical 会消解 ".."，别名与主库目录规范化后相等。
        // 注意别名必须经 dir 自身折返——父目录/.. 指向的是兄弟位置而非 dir）。
        Check(!db.CreateCheckpoint(dir.generic_string()).ok(),
            "case4 同主库目录拒绝");
        const std::string alias = (dir / ".." / dir.filename()).generic_string();
        Check(!db.CreateCheckpoint(alias).ok(), "case4 主库目录别名拒绝");
        Check(!db.CreateCheckpoint("").ok(), "case4 空路径拒绝");

        // 清掉占位文件后同一目录可正常创建（幂等复用空目录）。
        fs::remove(ckpt / "occupied.txt");
        Check(db.CreateCheckpoint(ckpt.generic_string()).ok(),
            "case4 清空后创建成功");
    }

    // ------------------------------------------------------------------------
    // case5: 检查点是完整功能库——独立读写打开、续写、重开校验。
    // ------------------------------------------------------------------------
    void Case5() {
        Step("case5: 检查点独立读写与续写");
        const fs::path dir = Root() / "case5";
        const fs::path ckpt = Root() / "case5_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        MakeFlushedDb(dir, 40);

        {
            lsm::DB db(OptFor(dir));
            Check(db.CreateCheckpoint(ckpt.generic_string()).ok(),
                "case5 CreateCheckpoint 成功");
        }  // 主库关闭（析构 final flush/compact 不影响检查点）。

        {
            lsm::DB cdb(OptFor(ckpt));   // 读写打开检查点（独立 LOCK）
            CheckKeys(cdb, 40, "case5 检查点读写打开全键一致");
            Check(cdb.Put(Key(40), Val(40)).ok(), "case5 检查点续写");
            Check(cdb.Flush().ok(), "case5 检查点 Flush");
        }
        {
            lsm::DB cdb(OptFor(ckpt));   // 重开校验持久化
            CheckKeys(cdb, 41, "case5 检查点重开含续写键");
        }
        // 主库重开: 检查点的续写不得泄漏回主库。
        {
            lsm::DB db(OptFor(dir));
            std::string got;
            Check(db.Get(Key(40), &got).IsNotFound(), "case5 主库不见检查点续写");
        }
    }

    // ------------------------------------------------------------------------
    // case6: 检查点放主库子目录——孤儿清理只删纯数字 .sst，不碰子目录。
    // ------------------------------------------------------------------------
    void Case6() {
        Step("case6: 主库子目录检查点与孤儿清理保护");
        const fs::path dir = Root() / "case6";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 30);
        const fs::path ckpt = dir / "checkpoints" / "snap1";

        {
            lsm::DB db(OptFor(dir));
            Check(db.CreateCheckpoint(ckpt.generic_string()).ok(),
                "case6 子目录检查点创建成功（逐层建目录）");
            // 主库继续写删并归并，制造孤儿清理场景。
            for (int i = 0; i < 30; ++i) db.Delete(Key(i));
            Check(db.Flush().ok(), "case6 主库 Flush");
            Check(db.Compact().ok(), "case6 主库 Compact");
        }
        // 主库重开: Recover 孤儿清理扫主库目录——子目录名不匹配纯数字.sst，
        // 检查点文件必须原样保留。
        {
            lsm::DB db(OptFor(dir));
            std::string got;
            Check(db.Get(Key(0), &got).IsNotFound(), "case6 主库重开删除生效");
        }
        Check(fs::exists(ckpt / "CURRENT"), "case6 孤儿清理后检查点 CURRENT 仍在");
        auto ro = lsm::DB::OpenReadOnly(OptFor(ckpt));
        CheckKeys(*ro, 30, "case6 孤儿清理后检查点全键可读");
        ro.reset();
    }

    // ------------------------------------------------------------------------
    // case7: 空库检查点 + 只读实例拒绝。
    // ------------------------------------------------------------------------
    void Case7() {
        Step("case7: 空库检查点与只读拒绝");
        const fs::path dir = Root() / "case7";
        const fs::path ckpt = Root() / "case7_ckpt";
        const fs::path ckpt2 = Root() / "case7_ckpt2";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        fs::remove_all(ckpt2);

        {
            lsm::DB db(OptFor(dir));   // 空库（未写任何键）
            Check(db.CreateCheckpoint(ckpt.generic_string()).ok(),
                "case7 空库 CreateCheckpoint 成功");
        }
        {
            lsm::DB cdb(OptFor(ckpt));
            std::string got;
            Check(cdb.Get(Key(0), &got).IsNotFound(), "case7 空检查点打开可读");
            Check(cdb.Put(Key(0), Val(0)).ok(), "case7 空检查点可写");
        }

        // 只读实例拒绝创建检查点（无刷盘语义）。
        MakeFlushedDb(dir, 5);
        auto ro = lsm::DB::OpenReadOnly(OptFor(dir));
        auto st = ro->CreateCheckpoint(ckpt2.generic_string());
        Check(!st.ok(), "case7 只读实例 CreateCheckpoint 拒绝");
        Check(!fs::exists(ckpt2 / "CURRENT"), "case7 拒绝后不落检查点文件");
        ro.reset();
    }

    // ------------------------------------------------------------------------
    // case8: 复制回退（替身 LinkFile 恒失败）+ 检查点上取快照读旧值。
    // ------------------------------------------------------------------------
    // 替身: 装饰真实文件系统，仅 LinkFile 恒返回 IOError，其余全部透传。
    // 目的: 强制 CreateCheckpoint 走 CopyFile 回退路径并验证数据完整。
    class NoLinkFileSystem final : public lsm::FileSystem {
    public:
        explicit NoLinkFileSystem(lsm::FileSystem* base) : base_(base) {}
        lsm::Status LinkFile(const std::string&, const std::string&) override {
            return lsm::Status::IOError("hard link disabled by test");
        }
        // 将复制委托给真实平台实现：POSIX 走写文件 Sync，Windows 走
        // CopyFileW + FlushFileBuffers，确保回退路径也验证平台持久化契约。
        lsm::Status CopyFile(const std::string& src, const std::string& dst) override {
            return base_->CopyFile(src, dst);
        }
        lsm::Status NewWritableFile(const std::string& p,
            std::unique_ptr<lsm::WritableFile>* r) override { return base_->NewWritableFile(p, r); }
        lsm::Status NewRandomAccessFile(const std::string& p,
            std::unique_ptr<lsm::RandomAccessFile>* r) override { return base_->NewRandomAccessFile(p, r); }
        lsm::Status FileExists(const std::string& p) override { return base_->FileExists(p); }
        lsm::Status GetFileSize(const std::string& p, uint64_t* s) override { return base_->GetFileSize(p, s); }
        lsm::Status DeleteFile(const std::string& p) override { return base_->DeleteFile(p); }
        lsm::Status TruncateFile(const std::string& p, uint64_t s) override { return base_->TruncateFile(p, s); }
        lsm::Status RenameFile(const std::string& a, const std::string& b) override { return base_->RenameFile(a, b); }
        lsm::Status CreateDirIfMissing(const std::string& p) override { return base_->CreateDirIfMissing(p); }
        lsm::Status GetChildren(const std::string& d, std::vector<std::string>* r) override { return base_->GetChildren(d, r); }
        lsm::Status SyncDir(const std::string& d) override { return base_->SyncDir(d); }
        lsm::Status NewAppendableFile(const std::string& p,
            std::unique_ptr<lsm::WritableFile>* r) override { return base_->NewAppendableFile(p, r); }
        lsm::Status LockFile(const std::string& p, void** h) override { return base_->LockFile(p, h); }
        lsm::Status UnlockFile(void* h) override { return base_->UnlockFile(h); }
    private:
        lsm::FileSystem* base_;
    };

    void Case8() {
        Step("case8: 复制回退与检查点快照");
        const fs::path dir = Root() / "case8";
        const fs::path ckpt = Root() / "case8_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        MakeFlushedDb(dir, 25);

        // 注入替身: LinkFile 恒失败 → CreateCheckpoint 必须回退复制成功。
        lsm::FileSystem* real = lsm::FileSystem::Default();
        NoLinkFileSystem nolink(real);
        lsm::FileSystem::SetDefaultForTesting(&nolink);
        {
            lsm::DB db(OptFor(dir));
            auto st = db.CreateCheckpoint(ckpt.generic_string());
            Check(st.ok(), "case8 硬链接不可用时复制回退成功");
        }
        lsm::FileSystem::SetDefaultForTesting(nullptr);   // 恢复真实文件系统

        // 复制品是独立数据: 链接计数 == 1（若平台恰好支持硬链接也不影响，
        // 替身已强制走复制）。
        bool all_single = true;
        for (const auto& e : fs::directory_iterator(ckpt)) {
            const std::string name = e.path().filename().generic_string();
            if (name.size() > 4 && name.compare(name.size() - 4, 4, ".sst") == 0) {
                std::error_code ec;
                auto cnt = fs::hard_link_count(e.path(), ec);
                if (!ec && cnt != 1) all_single = false;
            }
        }
        Check(all_single, "case8 复制回退产物链接计数 == 1");

        // 检查点上取快照: 快照后改写+Flush，快照读仍见旧值（B.3 能力叠加）。
        {
            lsm::DB cdb(OptFor(ckpt));
            CheckKeys(cdb, 25, "case8 复制检查点全键一致");
            auto snap = cdb.GetSnapshot();
            Check(cdb.Put(Key(0), "changed").ok(), "case8 检查点改写");
            Check(cdb.Flush().ok(), "case8 检查点 Flush");
            std::string got;
            auto st = cdb.Get(Key(0), &got, snap.get());
            Check(st.ok() && got == Val(0), "case8 检查点快照读旧值");
            CheckKeyVal(cdb, Key(0), "changed", "case8 当前读见新值");
        }
    }

    // ------------------------------------------------------------------------
    // case9: CreateCheckpoint 中 SnapshotForCheckpoint 对新 MANIFEST 执行
    // Append 时抛异常。DB API 应返回 IOError，清理本次目录内半成品文件，
    // 主库保持可读；故障消耗后，同一目标目录必须可以重新创建成功。
    // ------------------------------------------------------------------------
    void Case9() {
        Step("case9: checkpoint exception cleanup and retry");
        const fs::path dir = Root() / "case9";
        const fs::path ckpt = Root() / "case9_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        MakeFlushedDb(dir, 12);

        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(
            lsm::FileSystem::Default(), plan);
        // 安装在 DB 构造前：源库长生命周期句柄也由装饰器创建；
        // 故障路径过滤为 ckpt，不会影响源库的 Flush/WAL/MANIFEST。
        test::ScopedFileSystemOverride override_fs(&injected);
        {
            lsm::DB db(OptFor(dir));
            plan->Arm(test::FaultPoint::kAppend, ckpt.generic_string(),
                test::FaultAction::kThrowException);
            const lsm::Status failed = db.CreateCheckpoint(ckpt.generic_string());
            Check(!failed.ok(),
                "case9 检查点 MANIFEST Append 抛异常转换为 IOError");
            Check(!plan->IsArmed(), "case9 检查点 Append 异常注入已命中");
            std::error_code ec;
            const bool empty_after_failure =
                fs::exists(ckpt, ec) && !ec && fs::is_empty(ckpt, ec) && !ec;
            Check(empty_after_failure,
                "case9 异常后检查点目录保留但半成品文件已清理");

            CheckKeyVal(db, Key(0), Val(0),
                "case9 检查点失败不影响主库数据");
            Check(db.Put("after-checkpoint-failure", "still-writable").ok(),
                "case9 检查点失败不冻结主库写入");

            const lsm::Status retried = db.CreateCheckpoint(ckpt.generic_string());
            Check(retried.ok(),
                "case9 故障解除后同一目标目录可重试创建");
        }
        if (fs::exists(ckpt) && !fs::is_empty(ckpt)) {
            lsm::DB checkpoint(OptFor(ckpt));
            CheckKeys(checkpoint, 12,
                "case9 重试生成的检查点可独立打开且全键一致");
            CheckKeyVal(checkpoint, Key(0), Val(0),
                "case9 重试检查点保留一致性点旧值");
            CheckKeyVal(checkpoint, "after-checkpoint-failure", "still-writable",
                "case9 重试检查点包含失败后主库继续写入的数据");
        } else {
            Check(false, "case9 重试检查点目录包含有效库文件");
        }
        fs::remove_all(dir);
        fs::remove_all(ckpt);
    }


    // ------------------------------------------------------------------------
    // case10: tracked WAL checkpoints must materialize every MANIFEST-published
    // empty segment, not only the active generation's segment zero placeholder.
    // ------------------------------------------------------------------------
    void Case10() {
        Step("case10: tracked WAL published segments in checkpoint");
        const fs::path dir = Root() / "case10";
        const fs::path ckpt = Root() / "case10_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);

        lsm::Options opt = OptFor(dir);
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 60'000'000;
        opt.wal_bytes_per_sync = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;

        std::vector<std::string> published_segments;
        {
            lsm::DB db(opt);
            Check(db.Put("checkpoint-key", "checkpoint-value").ok(),
                "case10 seed write succeeds");
            Check(db.Flush().ok(),
                "case10 flush creates a fresh active tracked generation");

            const auto deadline = std::chrono::steady_clock::now() +
                std::chrono::seconds(10);
            while (published_segments.size() < 9 &&
                std::chrono::steady_clock::now() < deadline) {
                uint64_t highest_generation = 0;
                for (const auto& entry : fs::directory_iterator(dir)) {
                    const std::string name = entry.path().filename().generic_string();
                    if (name.rfind("WAL-", 0) != 0 ||
                        name.find("_1.log") == std::string::npos)
                        continue;
                    const size_t suffix = name.find('_');
                    if (suffix == std::string::npos) continue;
                    uint64_t generation = 0;
                    try { generation = std::stoull(name.substr(4, suffix - 4)); }
                    catch (...) { continue; }
                    highest_generation = (std::max)(highest_generation, generation);
                }
                if (highest_generation != 0) {
                    const std::string stem = "WAL-" + std::to_string(highest_generation);
                    std::vector<std::string> observed;
                    for (uint32_t segment = 0; segment <= 8; ++segment) {
                        const fs::path candidate = dir /
                            (segment == 0 ? stem + ".log"
                                : stem + "_" + std::to_string(segment) + ".log");
                        if (fs::exists(candidate))
                            observed.push_back(candidate.filename().generic_string());
                    }
                    if (observed.size() > published_segments.size())
                        published_segments = std::move(observed);
                }
                if (published_segments.empty())
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            Check(published_segments.size() >= 9,
                "case10 background prebuild published segment zero and all eight higher segments");
            Check(db.CreateCheckpoint(ckpt.generic_string()).ok(),
                "case10 checkpoint creation succeeds with tracked WAL generation");
        }

        bool all_segments_present = !published_segments.empty();
        for (const auto& name : published_segments)
            all_segments_present = all_segments_present && fs::exists(ckpt / name);
        Check(all_segments_present,
            "case10 checkpoint contains every published segment referenced by MANIFEST");

        auto checkpoint = lsm::DB::OpenReadOnly(OptFor(ckpt));
        Check(checkpoint != nullptr,
            "case10 checkpoint with tracked WAL high-water opens read-only");
        if (checkpoint) {
            CheckKeyVal(*checkpoint, "checkpoint-key", "checkpoint-value",
                "case10 checkpoint preserves flushed data");
        }
        checkpoint.reset();
        fs::remove_all(dir);
        fs::remove_all(ckpt);
    }


    // ------------------------------------------------------------------------
    // case11: concurrent CreateCheckpoint calls serialize their write gates
    // without blocking the first checkpoint's internal Flush/rotation.
    // ------------------------------------------------------------------------
    void Case11() {
        Step("case11: concurrent checkpoint serialization");
        const fs::path dir = Root() / "case11";
        const fs::path ckpt_a = Root() / "case11_a";
        const fs::path ckpt_b = Root() / "case11_b";
        fs::remove_all(dir);
        fs::remove_all(ckpt_a);
        fs::remove_all(ckpt_b);
        {
            lsm::DB db(OptFor(dir));
            bool seed_ok = true;
            for (int i = 0; i < 32; ++i)
                seed_ok = db.Put(Key(i), Val(i)).ok() && seed_ok;
            Check(seed_ok, "case11 all seed writes succeed");

            lsm::Status status_a;
            lsm::Status status_b;
            std::thread first([&] { status_a = db.CreateCheckpoint(ckpt_a.generic_string()); });
            std::thread second([&] { status_b = db.CreateCheckpoint(ckpt_b.generic_string()); });
            first.join();
            second.join();
            Check(status_a.ok() && status_b.ok(),
                "case11 two concurrent checkpoint calls both complete successfully");

            auto a = lsm::DB::OpenReadOnly(OptFor(ckpt_a));
            auto b = lsm::DB::OpenReadOnly(OptFor(ckpt_b));
            Check(a != nullptr && b != nullptr,
                "case11 both serialized checkpoints independently open read-only");
            if (a) CheckKeys(*a, 32, "case11 first checkpoint contains all pre-gate writes");
            if (b) CheckKeys(*b, 32, "case11 second checkpoint contains all pre-gate writes");
            b.reset();
            a.reset();
        }
        fs::remove_all(dir);
        fs::remove_all(ckpt_a);
        fs::remove_all(ckpt_b);
    }


    // ------------------------------------------------------------------------
    // case12: same-target concurrent calls are serialized before directory
    // validation; exactly one may create the checkpoint, the other must reject
    // the now-nonempty target without modifying the completed image.
    // ------------------------------------------------------------------------
    void Case12() {
        Step("case12: same-target checkpoint race");
        const fs::path dir = Root() / "case12";
        const fs::path ckpt = Root() / "case12_ckpt";
        fs::remove_all(dir);
        fs::remove_all(ckpt);
        {
            lsm::DB db(OptFor(dir));
            bool seed_ok = true;
            for (int i = 0; i < 16; ++i)
                seed_ok = db.Put(Key(i), Val(i)).ok() && seed_ok;
            Check(seed_ok, "case12 seed writes succeed");

            lsm::Status status_a;
            lsm::Status status_b;
            std::thread first([&] { status_a = db.CreateCheckpoint(ckpt.generic_string()); });
            std::thread second([&] { status_b = db.CreateCheckpoint(ckpt.generic_string()); });
            first.join();
            second.join();
            const bool exactly_one_created =
                (status_a.ok() && status_b.code() == lsm::Code::kInvalidArgument) ||
                (status_b.ok() && status_a.code() == lsm::Code::kInvalidArgument);
            Check(exactly_one_created,
                "case12 exactly one same-target call succeeds and the other rejects nonempty dir");
        }
        auto checkpoint = lsm::DB::OpenReadOnly(OptFor(ckpt));
        Check(checkpoint != nullptr,
            "case12 completed same-target checkpoint remains independently openable");
        if (checkpoint)
            CheckKeys(*checkpoint, 16, "case12 checkpoint retains all seed data");
        checkpoint.reset();
        fs::remove_all(dir);
        fs::remove_all(ckpt);
    }

    // ------------------------------------------------------------------------
    // case13: a checkpoint directory's own name must be durable in its parent.
    // SyncDir(checkpoint) only persists entries inside the directory; it does
    // not persist the checkpoint directory entry in the parent directory.
    // ------------------------------------------------------------------------
    void Case13() {
        Step("case13: checkpoint parent-directory durability");
        const fs::path db_dir = Root() / "case13_db";
        const fs::path parent = Root() / "case13_parent_sync" / "nested";
        const fs::path checkpoint = parent / "checkpoint";
        fs::remove_all(db_dir);
        fs::remove_all(Root() / "case13_parent_sync");
        MakeFlushedDb(db_dir, 4);

        auto plan = std::make_shared<test::FaultPlan>();
        {
            test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);
            {
                lsm::DB db(OptFor(db_dir));
                plan->Arm(test::FaultPoint::kSyncDir, parent.generic_string());
                const lsm::Status failed = db.CreateCheckpoint(checkpoint.generic_string());
                Check(!failed.ok(),
                    "case13 parent SyncDir failure prevents successful checkpoint return");
                Check(!plan->IsArmed(),
                    "case13 parent SyncDir failure injection was actually reached");
                Check(fs::exists(checkpoint) && fs::is_empty(checkpoint),
                    "case13 failed parent SyncDir leaves only an empty target directory");

                const lsm::Status retried = db.CreateCheckpoint(checkpoint.generic_string());
                Check(retried.ok(),
                    "case13 checkpoint succeeds after parent SyncDir fault is consumed");
                auto opened = lsm::DB::OpenReadOnly(OptFor(checkpoint));
                Check(opened != nullptr,
                    "case13 checkpoint is independently readable after successful retry");
                if (opened)
                    CheckKeys(*opened, 4, "case13 retried checkpoint retains all source keys");
                opened.reset();
            }
        }
        fs::remove_all(db_dir);
        fs::remove_all(Root() / "case13_parent_sync");
    }

    // ------------------------------------------------------------------------
    // case14: the final checkpoint-directory SyncDir can fail after CURRENT
    // and all data artifacts have been materialized. Cleanup must itself try
    // to persist deletions so a failed attempt does not leave a stale partial
    // directory that blocks a safe retry after restart.
    // ------------------------------------------------------------------------
    void Case14() {
        Step("case14: final checkpoint SyncDir failure cleanup durability");
        const fs::path db_dir = Root() / "case14_db";
        const fs::path checkpoint = Root() / "case14_checkpoint";
        fs::remove_all(db_dir);
        fs::remove_all(checkpoint);

        auto plan = std::make_shared<test::FaultPlan>();
        {
            test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
            test::ScopedFileSystemOverride override_fs(&injected);
            lsm::DB db(OptFor(db_dir));
            for (int i = 0; i < 4; ++i)
                Check(db.Put(Key(i), Val(i)).ok(), "case14 seed write succeeds");

            // SnapshotForCheckpoint syncs the target directory twice
            // (MANIFEST, then CURRENT); the third matching call is the final
            // SyncDir after SST/WAL artifacts have been created.
            plan->ArmAfter(test::FaultPoint::kSyncDir,
                checkpoint.generic_string(), 2);
            const lsm::Status failed = db.CreateCheckpoint(checkpoint.generic_string());
            Check(!failed.ok(),
                "case14 injected final checkpoint SyncDir failure is returned");
            Check(!plan->IsArmed(),
                "case14 final SyncDir failure injection was actually reached");
            Check(fs::exists(checkpoint) && fs::is_empty(checkpoint),
                "case14 failed attempt removes all artifacts and syncs the empty directory");

            Check(db.Put(Key(4), Val(4)).ok(),
                "case14 checkpoint failure leaves the main DB writable");
            const lsm::Status retried = db.CreateCheckpoint(checkpoint.generic_string());
            Check(retried.ok(),
                "case14 same target can be retried after durable cleanup");
            auto opened = lsm::DB::OpenReadOnly(OptFor(checkpoint));
            Check(opened != nullptr,
                "case14 retried checkpoint opens independently");
            if (opened) {
                CheckKeys(*opened, 5,
                    "case14 retried checkpoint contains pre-failure and post-failure writes");
                CheckKeyVal(*opened, Key(4), Val(4),
                    "case14 retried checkpoint includes the write after the failed attempt");
            }
            opened.reset();
        }
        fs::remove_all(db_dir);
        fs::remove_all(checkpoint);
    }

}  // namespace

int main(int argc, char** argv) {
    const int only = (argc > 1) ? std::atoi(argv[1]) : 0;
    struct CaseEntry { int id; void (*fn)(); };
    const CaseEntry cases[] = {
        {1, Case1}, {2, Case2}, {3, Case3}, {4, Case4},
        {5, Case5}, {6, Case6}, {7, Case7}, {8, Case8}, {9, Case9}, {10, Case10}, {11, Case11}, {12, Case12}, {13, Case13}, {14, Case14},
    };
    for (const auto& c : cases) {
        if (only == 0 || only == c.id) c.fn();
    }
    if (g_failures == 0) {
        std::printf("[  PASS ] checkpoint tests: all checks OK\n");
        return 0;
    }
    std::printf("[  FAIL ] checkpoint tests: %d check(s) failed\n", g_failures);
    return 1;
}