// ============================================================================
// 文件: tests/test_write_options.cpp
// 模块: WriteOptions 按批 sync 专项验证（lsm_write_options_test，生产化 B.2）
//
// 契约: 有效 sync = WriteOptions.sync || Options.sync_wal；组提交合并批内
//       任一写者要求 sync 即整批 fsync（取最高要求，只多不少）。
//       旧签名（不带 WriteOptions）等价 WriteOptions{}，默认行为不变。
//
// 各 case 守护点:
//   case1: 全局 sync_wal=false + wo.sync=true——WAL 确实发生 fsync
//          （Sync 故障注入证明），失败批不进 memtable；WAL 写失败置粘滞
//          错误拒写当前 WAL（既有契约），重开恢复；失败批字节已在 WAL
//          （Append 先于 Sync），重放可见属既有语义（从未向用户确认）。
//   case2: 全局 sync_wal=false + 默认写——全程零 fsync（装填的 Sync 故障
//          不被消耗），守护"默认行为不变"。
//   case3: 全局 sync_wal=true + wo.sync=false——仍每批 fsync（OR 语义），
//          注入错误传播且故障已消耗。
//   case4: 多线程混合 sync/非 sync 并发写（spin 路径 + 就地编码），
//          全部成功、全部可读、重启后全部可恢复（组内取最高不丢数据）。
//   case5: Delete/Write 的 sync 重载同样触发 fsync；sync Delete 失败后
//          原值仍在（墓碑未进 memtable）且粘滞拒写；重开后 sync Write 成功。
//   case6: 用户态写缓冲开启时按批 sync 仍真实落盘（Sync 排空缓冲），
//          不 Flush 直接重开数据可读。
//   case7: 预算刷盘模式下 wo.sync=true 显式要求不被降级（Sync 故障被
//          本批消耗，失败批不进 memtable）——B.2 契约在预算模式下成立。
//   case8: 预算模式默认写不逐批 fsync（故障不被消耗），关闭后重开可恢复。
//   case9: Merge 的 sync 重载触发 fsync（A9）；失败批 operand 不进 memtable
//          （基础值原样）、粘滞拒写；重开重放 operand 后 sync Merge 续接；
//          再重开整链完整；未设 MergeOperator 时 sync 重载 InvalidArgument
//          且不消耗 Sync 故障（校验先于写 WAL）。
//   case10: DeleteRange 的 sync 重载触发 fsync（A9）；失败后区间键值原样、
//           粘滞拒写；重开后 sync DeleteRange 成功（[begin,end) 语义验证），
//           再重开区间删除持久生效、区间外键不受影响。
//   case11: Merge/DeleteRange 旧签名与显式 WriteOptions{} 默认写零 fsync
//           （故障不被消耗）；不 Flush 直接重开，merge 链与区间删除全部
//           可恢复（kMerge/kRangeDeletion 的 WAL 重放覆盖）。
// 注意事项: 可传 argv[1]=1..11 单跑某个 case；默认全跑。故障注入只命中
//           WAL 文件（路径含 ".log"），SST/MANIFEST 的 Sync 不受影响。
// ============================================================================
#include "lsm/db.h"
#include "lsm/merge_operator.h"
#include "lsm/options.h"
#include "lsm/write_options.h"
#include "test_support.h"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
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

    // 功能: 测试数据根目录；LSM_TEST_DB_ROOT 优先（原生文件系统）。
    fs::path Root() {
        const char* configured = std::getenv("LSM_TEST_DB_ROOT");
        fs::path root = configured ? fs::path(configured)
            : fs::temp_directory_path() / "lsm_write_options_tests";
        fs::create_directories(root);
        return root;
    }

    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // 功能: 构造基础选项。大 memtable 避免测试期轮转/flush 干扰；
    //       开写路径统计以便断言 wal_sync_ns（fsync 确实发生的第二证据）。
    lsm::Options BaseOptions(const fs::path& dir) {
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = false;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.collect_write_path_stats = true;
        return opt;
    }

    // 功能: 重开数据库校验 [0, n) 全部键值可读且一致。
    bool ReopenAndVerify(const fs::path& dir, int n) {
        lsm::Options opt = BaseOptions(dir);
        lsm::DB db(opt);
        std::string got;
        for (int i = 0; i < n; ++i) {
            auto st = db.Get(Key(i), &got);
            if (!st.ok() || got != Val(i)) return false;
        }
        return true;
    }

    std::string BaseWalFilter(const fs::path& dir) {
        for (const auto& entry : fs::directory_iterator(dir)) {
            const std::string name = entry.path().filename().generic_string();
            if (name.rfind("WAL-", 0) == 0 &&
                entry.path().extension() == ".log" &&
                name.find('_') == std::string::npos)
                return name;
        }
        return "wal.log";
    }

    // ------------------------------------------------------------------------
    // case1: 全局异步档下 wo.sync=true 必须真实 fsync——用一次性 Sync 故障
    //        证明 fsync 被调用；失败批不得进 memtable。WAL 写失败的既有契约
    //        是粘滞拒写当前 WAL（last_error_）+ 推进已消耗号段，重开恢复。
    // ------------------------------------------------------------------------
    void TestSyncTrueForcesFsync() {
        const fs::path dir = Root() / "sync_true";
        fs::remove_all(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::DB db(BaseOptions(dir));
            // 只匹配 WAL 文件（WAL-*.log / wal.log），不误伤 MANIFEST/SST。
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            lsm::WriteOptions wo;
            wo.sync = true;
            auto st = db.Put(Key(0), Val(0), wo);
            Check(!st.ok() && st.code() == lsm::Code::kIOError,
                "case1 wo.sync=true 触发 WAL fsync 且注入错误传播为 IOError");
            Check(!plan->IsArmed(), "case1 Sync 故障已消耗（fsync 确实发生）");
            std::string got;
            Check(db.Get(Key(0), &got).IsNotFound(),
                "case1 fsync 失败的批未进 memtable（读不到）");
            // 既有契约：WAL 写失败置粘滞 last_error_，当前 WAL 后续写入一律
            // 拒绝（直到轮转换 WAL 或重开）；DB 层同时推进已消耗号段。
            auto after = db.Put(Key(1), Val(1));
            Check(!after.ok() && after.code() == lsm::Code::kIOError,
                "case1 WAL 写失败后粘滞拒写（既有契约）");
        }
        // 重开（真实文件系统）：失败批字节已在 WAL（Append 先于 Sync），
        // 重放可见属既有语义——该批从未向用户确认，不构成丢已确认数据。
        {
            lsm::DB db(BaseOptions(dir));
            std::string got;
            Check(db.Get(Key(0), &got).ok() && got == Val(0),
                "case1 重开正常，未确认批的 WAL 字节按既有语义重放");
            Check(db.Put(Key(2), Val(2)).ok(), "case1 重开后写入服务恢复");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case2: 默认写（旧签名与 WriteOptions{}）在全局异步档下零 fsync。
    //        装填的 Sync 故障若被消耗即说明默认行为被改变——守护回归。
    // ------------------------------------------------------------------------
    void TestDefaultNoFsync() {
        const fs::path dir = Root() / "default_async";
        fs::remove_all(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::DB db(BaseOptions(dir));
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            bool ok = true;
            for (int i = 0; i < 16; ++i) {
                // 旧签名与显式默认 WriteOptions 交替，二者语义必须一致。
                auto st = (i % 2 == 0) ? db.Put(Key(i), Val(i))
                                       : db.Put(Key(i), Val(i), lsm::WriteOptions{});
                if (!st.ok()) { ok = false; break; }
            }
            Check(ok, "case2 默认写全部成功（未触发任何 fsync）");
            Check(plan->IsArmed(), "case2 Sync 故障未被消耗（默认路径零 fsync）");
            Check(db.GetStats().write_path.wal_sync_ns == 0,
                "case2 wal_sync_ns 为 0（默认路径无 fsync 耗时）");
        }
        Check(ReopenAndVerify(dir, 16), "case2 默认写入重启后全部可读");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case3: 全局 sync_wal=true 时 wo.sync=false 不能削弱持久化（OR 语义）。
    // ------------------------------------------------------------------------
    void TestGlobalSyncWins() {
        const fs::path dir = Root() / "global_sync";
        fs::remove_all(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::Options opt = BaseOptions(dir);
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;   // 严格每批 fsync（故障注入精确命中）
            lsm::DB db(opt);
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            lsm::WriteOptions wo;   // sync=false
            auto st = db.Put(Key(0), Val(0), wo);
            Check(!st.ok() && st.code() == lsm::Code::kIOError,
                "case3 全局 sync_wal=true 时 wo.sync=false 仍 fsync（错误传播）");
            Check(!plan->IsArmed(), "case3 Sync 故障已消耗（全局口径未被削弱）");
            // WAL 粘滞错误：当前 WAL 后续写入一律拒绝（既有契约）。
            auto after = db.Put(Key(1), Val(1), wo);
            Check(!after.ok() && after.code() == lsm::Code::kIOError,
                "case3 WAL 写失败后粘滞拒写（既有契约）");
        }
        {
            lsm::Options opt = BaseOptions(dir);
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;   // 严格每批 fsync（与写入段同口径）
            lsm::DB db(opt);
            lsm::WriteOptions wo;   // sync=false：全局口径仍强制 fsync
            Check(db.Put(Key(1), Val(1), wo).ok(), "case3 重开后写入服务恢复");
            std::string got;
            Check(db.Get(Key(1), &got).ok() && got == Val(1), "case3 重开后新写入可读");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case4: 多线程混合 sync/非 sync 并发写（spin 路径 + 就地编码全覆盖）。
    //        组提交合并批内取最高 sync 要求：全部成功、全部可读、重启可恢复。
    // ------------------------------------------------------------------------
    void TestMixedConcurrent() {
        const fs::path dir = Root() / "mixed_mt";
        fs::remove_all(dir);
        constexpr int kThreads = 4;
        constexpr int kPerThread = 200;
        {
            lsm::Options opt = BaseOptions(dir);
            opt.wal_spin_ns = 12000;        // spin 等待路径
            opt.wal_direct_encode = true;   // 就地编码路径
            lsm::DB db(opt);
            std::atomic<int> failures{ 0 };
            std::vector<std::thread> workers;
            for (int t = 0; t < kThreads; ++t) {
                workers.emplace_back([&db, &failures, t] {
                    for (int i = 0; i < kPerThread; ++i) {
                        const int id = t * kPerThread + i;
                        lsm::WriteOptions wo;
                        wo.sync = (i % 2 == 0);   // 一半写者要求 sync，一半不要求
                        if (!db.Put(Key(id), Val(id), wo).ok())
                            failures.fetch_add(1, std::memory_order_relaxed);
                    }
                });
            }
            for (auto& w : workers) w.join();
            Check(failures.load() == 0, "case4 混合 sync 并发写全部成功");
            bool visible = true;
            std::string got;
            for (int id = 0; id < kThreads * kPerThread; ++id) {
                auto st = db.Get(Key(id), &got);
                if (!st.ok() || got != Val(id)) { visible = false; break; }
            }
            Check(visible, "case4 全部写入立即读可见");
            Check(db.GetStats().write_path.wal_sync_ns > 0,
                "case4 存在 fsync（sync 写者的要求被满足）");
        }
        Check(ReopenAndVerify(dir, kThreads * kPerThread),
            "case4 混合并发写重启后全部可恢复");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case5: Delete/Write 的 sync 重载同样触发 fsync；sync Delete 失败后
    //        原值仍在（墓碑未进 memtable）且粘滞拒写；重开后 sync Write
    //        批量提交成功且再次重启可读。
    // ------------------------------------------------------------------------
    void TestDeleteWriteSync() {
        const fs::path dir = Root() / "delete_write";
        fs::remove_all(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::DB db(BaseOptions(dir));
            Check(db.Put(Key(0), Val(0)).ok(), "case5 预置键值成功");
            // sync Delete：注入 Sync 故障证明墓碑批也走 fsync。
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            lsm::WriteOptions wo;
            wo.sync = true;
            auto st = db.Delete(Key(0), wo);
            Check(!st.ok() && st.code() == lsm::Code::kIOError,
                "case5 sync Delete 触发 fsync 且错误传播");
            Check(!plan->IsArmed(), "case5 Delete 路径 Sync 故障已消耗");
            std::string got;
            Check(db.Get(Key(0), &got).ok() && got == Val(0),
                "case5 Delete 失败后原值仍可见（墓碑未进 memtable）");
            Check(db.GetStats().write_path.wal_sync_ns > 0,
                "case5 Delete 路径发生 fsync");
            // WAL 粘滞错误：当前 WAL 后续写入一律拒绝（既有契约）。
            auto after = db.Put(Key(9), Val(9));
            Check(!after.ok() && after.code() == lsm::Code::kIOError,
                "case5 WAL 写失败后粘滞拒写（既有契约）");
        }
        // 重开后用 sync Write（多条批）验证批量路径：成功且重启可读。
        {
            lsm::DB db(BaseOptions(dir));
            lsm::WriteOptions wo;
            wo.sync = true;
            lsm::WriteBatch batch;
            batch.Put(Key(1), Val(1));
            batch.Put(Key(2), Val(2));
            Check(db.Write(batch, wo).ok(), "case5 重开后 sync Write 批量提交成功");
        }
        {
            lsm::DB db(BaseOptions(dir));
            std::string got;
            Check(db.Get(Key(1), &got).ok() && got == Val(1)
                && db.Get(Key(2), &got).ok() && got == Val(2),
                "case5 sync Write 批再次重启后全部可读");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case6: 用户态写缓冲开启时按批 sync 仍真实落盘（Sync 先排空缓冲），
    //        不 Flush 直接重开数据可读——断电语义不因缓冲而削弱。
    // ------------------------------------------------------------------------
    void TestSyncWithWriteBuffer() {
        const fs::path dir = Root() / "buffered_sync";
        fs::remove_all(dir);
        constexpr int N = 8;
        {
            lsm::Options opt = BaseOptions(dir);
            opt.write_buffer_bytes = 64 * 1024;   // 小写入先聚合在用户态缓冲
            lsm::DB db(opt);
            lsm::WriteOptions wo;
            wo.sync = true;
            bool ok = true;
            for (int i = 0; i < N; ++i)
                if (!db.Put(Key(i), Val(i), wo).ok()) { ok = false; break; }
            Check(ok, "case6 缓冲开启下按批 sync 写全部成功");
            Check(db.GetStats().write_path.wal_sync_ns > 0,
                "case6 缓冲路径同样发生 fsync");
            // 不 Flush 直接析构：数据只在 WAL（Sync 已排空缓冲并落盘）。
        }
        Check(ReopenAndVerify(dir, N), "case6 不 Flush 重开后按批 sync 数据全部可读");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case7: 预算刷盘模式（sync_wal=true + wal_sync_interval_us）下，
    //        WriteOptions.sync=true 的显式要求不得被静默降级——注入 Sync
    //        故障只匹配当前 segment 0（BaseWalFilter），不允许后台预建的
    //        WAL-N_1.log 等其它段抢先消耗注入，确保故障命中本批 Sync。
    //        守护 B.2 契约在预算模式下依然成立。
    // ------------------------------------------------------------------------
    void TestBudgetExplicitSyncHonored() {
        const fs::path dir = Root() / "budget_explicit";
        fs::remove_all(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::Options opt = BaseOptions(dir);
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 60u * 1000u * 1000u;  // 后台窗口远大于测试时长
            opt.wal_group_commit_us = 0;
            opt.wal_preallocate_bytes = 0;
            lsm::DB db(opt);
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            lsm::WriteOptions wo;
            wo.sync = true;
            auto st = db.Put(Key(0), Val(0), wo);
            Check(!st.ok() && st.code() == lsm::Code::kIOError,
                "case7 预算模式下 wo.sync=true 仍返回前 fsync（错误传播）");
            Check(!plan->IsArmed(), "case7 Sync 故障已消耗（显式要求未被预算降级）");
            std::string got;
            Check(db.Get(Key(0), &got).IsNotFound(),
                "case7 fsync 失败的批未进 memtable");
        }
        {
            lsm::Options opt = BaseOptions(dir);
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 60u * 1000u * 1000u;
            lsm::DB db(opt);
            Check(db.Put(Key(2), Val(2)).ok(), "case7 重开后写入服务恢复");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case8: 预算模式下默认写（wo.sync=false）不逐批 fsync——写入期间装填的
    //        Sync 故障不被消耗；关闭落盘后重开数据全部可恢复。
    // ------------------------------------------------------------------------
    void TestBudgetDefaultNoPerBatchSync() {
        const fs::path dir = Root() / "budget_default";
        fs::remove_all(dir);
        constexpr int N = 32;
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::Options opt = BaseOptions(dir);
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 60u * 1000u * 1000u;
            opt.wal_group_commit_us = 0;
            opt.wal_preallocate_bytes = 0;
            lsm::DB db(opt);
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            bool ok = true;
            for (int i = 0; i < N; ++i)
                if (!db.Put(Key(i), Val(i)).ok()) { ok = false; break; }
            Check(ok, "case8 预算模式默认写全部成功");
            Check(plan->IsArmed(), "case8 写入期间零 fsync（故障未被消耗）");
        }
        Check(ReopenAndVerify(dir, N), "case8 预算模式关闭落盘后重开全部可读");
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case9 (A9): Merge 的 sync 重载与 Put/Delete/Write 同契约——真实 fsync、
    //        失败批 operand 不进 memtable、WAL 粘滞拒写、重开重放可恢复。
    //        另守护：未设 MergeOperator 时校验先于写路径（不消耗 Sync 故障）。
    // ------------------------------------------------------------------------
    void TestMergeSync() {
        const fs::path dir = Root() / "merge_sync";
        fs::remove_all(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::DB db(BaseOptions(dir));
            // 前置校验：未设算子的 sync Merge 必须 InvalidArgument 且不触发 fsync。
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            lsm::WriteOptions wo;
            wo.sync = true;
            auto pre = db.Merge("m", "a", wo);
            Check(!pre.ok() && pre.code() == lsm::Code::kInvalidArgument,
                "case9 未设算子的 sync Merge 返回 InvalidArgument");
            Check(plan->IsArmed(), "case9 前置校验失败不消耗 Sync 故障（未写 WAL）");
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            Check(db.Put("m", "base").ok(), "case9 预置 merge 基础值成功");
            // sync Merge：注入 Sync 故障证明 operand 批也走 fsync。
            auto st = db.Merge("m", "a", wo);
            Check(!st.ok() && st.code() == lsm::Code::kIOError,
                "case9 sync Merge 触发 fsync 且错误传播");
            Check(!plan->IsArmed(), "case9 Merge 路径 Sync 故障已消耗");
            std::string got;
            Check(db.Get("m", &got).ok() && got == "base",
                "case9 Merge 失败后基础值原样（operand 未进 memtable）");
            Check(db.GetStats().write_path.wal_sync_ns > 0,
                "case9 Merge 路径发生 fsync");
            auto after = db.Put(Key(9), Val(9));
            Check(!after.ok() && after.code() == lsm::Code::kIOError,
                "case9 WAL 写失败后粘滞拒写（既有契约）");
        }
        // 重开：失败批字节已在 WAL（Append 先于 Sync），operand 重放可见属
        // 既有语义（该批从未向用户确认）。重设算子后 sync Merge 续接成功。
        {
            lsm::DB db(BaseOptions(dir));
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            std::string got;
            Check(db.Get("m", &got).ok() && got == "basea",
                "case9 重开后未确认批 operand 按既有语义重放");
            lsm::WriteOptions wo;
            wo.sync = true;
            Check(db.Merge("m", "b", wo).ok(), "case9 重开后 sync Merge 续接成功");
            Check(db.Get("m", &got).ok() && got == "baseab",
                "case9 sync Merge 后读己之写立即成立");
        }
        {
            lsm::DB db(BaseOptions(dir));
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            std::string got;
            Check(db.Get("m", &got).ok() && got == "baseab",
                "case9 merge 链再次重启后完整（kMerge WAL 重放）");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case10 (A9): DeleteRange 的 sync 重载同契约——真实 fsync、失败后区间
    //        键值原样（range tombstone 未进 memtable）、粘滞拒写；重开后
    //        sync DeleteRange 成功且 [begin,end) 语义正确，再重开持久生效。
    // ------------------------------------------------------------------------
    void TestDeleteRangeSync() {
        const fs::path dir = Root() / "range_sync";
        fs::remove_all(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::DB db(BaseOptions(dir));
            bool seeded = true;
            for (int i = 0; i < 8; ++i)
                if (!db.Put(Key(i), Val(i)).ok()) { seeded = false; break; }
            Check(seeded, "case10 预置区间键值成功");
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            lsm::WriteOptions wo;
            wo.sync = true;
            auto st = db.DeleteRange(Key(2), Key(6), wo);
            Check(!st.ok() && st.code() == lsm::Code::kIOError,
                "case10 sync DeleteRange 触发 fsync 且错误传播");
            Check(!plan->IsArmed(), "case10 DeleteRange 路径 Sync 故障已消耗");
            bool intact = true;
            std::string got;
            for (int i = 2; i < 6; ++i) {
                auto s = db.Get(Key(i), &got);
                if (!s.ok() || got != Val(i)) { intact = false; break; }
            }
            Check(intact, "case10 DeleteRange 失败后区间键值原样（墓碑未进 memtable）");
            Check(db.GetStats().write_path.wal_sync_ns > 0,
                "case10 DeleteRange 路径发生 fsync");
            auto after = db.Put(Key(9), Val(9));
            Check(!after.ok() && after.code() == lsm::Code::kIOError,
                "case10 WAL 写失败后粘滞拒写（既有契约）");
        }
        // 重开后 sync DeleteRange：区间 [2,6) 删除、边界与区间外不受影响。
        {
            lsm::DB db(BaseOptions(dir));
            lsm::WriteOptions wo;
            wo.sync = true;
            Check(db.DeleteRange(Key(2), Key(6), wo).ok(),
                "case10 重开后 sync DeleteRange 成功");
            std::string got;
            bool gone = true;
            for (int i = 2; i < 6; ++i)
                if (!db.Get(Key(i), &got).IsNotFound()) { gone = false; break; }
            Check(gone, "case10 区间内键全部删除");
            Check(db.Get(Key(1), &got).ok() && got == Val(1)
                && db.Get(Key(6), &got).ok() && got == Val(6)
                && db.Get(Key(7), &got).ok() && got == Val(7),
                "case10 [begin,end) 边界与区间外键不受影响");
        }
        {
            lsm::DB db(BaseOptions(dir));
            std::string got;
            bool gone = true;
            for (int i = 2; i < 6; ++i)
                if (!db.Get(Key(i), &got).IsNotFound()) { gone = false; break; }
            Check(gone && db.Get(Key(6), &got).ok() && got == Val(6),
                "case10 区间删除再次重启后持久生效（kRangeDeletion WAL 重放）");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // case11 (A9): Merge/DeleteRange 旧签名与显式 WriteOptions{} 默认写零
    //        fsync（装填故障不被消耗）；不 Flush 直接重开，merge 链与区间
    //        删除全部可恢复——默认行为不变 + 重放覆盖双守护。
    // ------------------------------------------------------------------------
    void TestMergeRangeDefaultNoFsync() {
        const fs::path dir = Root() / "merge_range_default";
        fs::remove_all(dir);
        auto plan = std::make_shared<test::FaultPlan>();
        auto real = lsm::FileSystem::Default();
        test::FaultInjectingFileSystem injected(real, plan);
        {
            test::ScopedFileSystemOverride guard(&injected);
            lsm::DB db(BaseOptions(dir));
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            plan->Arm(test::FaultPoint::kSync, BaseWalFilter(dir));
            bool ok = db.Put("m", "base").ok()
                && db.Merge("m", "a").ok()                              // 旧签名
                && db.Merge("m", "b", lsm::WriteOptions{}).ok();        // 显式默认
            for (int i = 0; i < 4 && ok; ++i) ok = db.Put(Key(i), Val(i)).ok();
            ok = ok && db.DeleteRange(Key(1), Key(3)).ok()              // 旧签名
                && db.DeleteRange(Key(3), Key(4), lsm::WriteOptions{}).ok();
            Check(ok, "case11 Merge/DeleteRange 默认写全部成功");
            Check(plan->IsArmed(), "case11 Sync 故障未被消耗（默认路径零 fsync）");
            Check(db.GetStats().write_path.wal_sync_ns == 0,
                "case11 wal_sync_ns 为 0（默认路径无 fsync 耗时）");
            // 不 Flush 直接析构：数据只在 WAL，重开须完整重放。
        }
        {
            lsm::DB db(BaseOptions(dir));
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            std::string got;
            Check(db.Get("m", &got).ok() && got == "baseab",
                "case11 不 Flush 重开后 merge 链完整");
            Check(db.Get(Key(0), &got).ok() && got == Val(0),
                "case11 区间外键重开后可读");
            bool gone = true;
            for (int i = 1; i < 4; ++i)
                if (!db.Get(Key(i), &got).IsNotFound()) { gone = false; break; }
            Check(gone, "case11 不 Flush 重开后区间删除全部生效");
        }
        fs::remove_all(dir);
    }

} // namespace

int main(int argc, char** argv) {
    const int only = (argc > 1) ? std::atoi(argv[1]) : 0;
    if (only == 0 || only == 1) TestSyncTrueForcesFsync();
    if (only == 0 || only == 2) TestDefaultNoFsync();
    if (only == 0 || only == 3) TestGlobalSyncWins();
    if (only == 0 || only == 4) TestMixedConcurrent();
    if (only == 0 || only == 5) TestDeleteWriteSync();
    if (only == 0 || only == 6) TestSyncWithWriteBuffer();
    if (only == 0 || only == 7) TestBudgetExplicitSyncHonored();
    if (only == 0 || only == 8) TestBudgetDefaultNoPerBatchSync();
    if (only == 0 || only == 9) TestMergeSync();
    if (only == 0 || only == 10) TestDeleteRangeSync();
    if (only == 0 || only == 11) TestMergeRangeDefaultNoFsync();
    if (g_failures == 0) {
        std::printf("write_options tests: all passed\n");
        return 0;
    }
    std::printf("write_options tests: %d check(s) FAILED\n", g_failures);
    return 1;
}