// ============================================================================
// 文件: tests/test_crash.cpp
// 模块: 崩溃注入矩阵驱动（lsm_crash_test，生产化 A.5）
//
// 职责: 逐模式拉起崩溃子进程 lsm_crash_worker（独立进程，在指定 I/O 时点
//       被 std::_Exit(3) "杀死"），崩溃后由本进程重开库，校验三条核心契约:
//   ① 确认零丢失: side_file 里登记过的键（Put 已返回 OK 且 WAL 已 fsync）
//      重开后必须全部可见且值正确——sync_wal=true 的持久化承诺；
//   ② 无撕裂污染: 未确认的键要么 NotFound 要么完整值，绝不允许半条记录；
//   ③ 崩溃可恢复: 默认恢复策略（WAL tolerate / MANIFEST strict）下重开
//      不抛 Corruption，且库可继续写入、Flush、再次重开。
//
// 原八种 I/O 崩溃模式 + 两种序号并发模式 + WAL 预算模式（详见 crash_worker.cpp 头注）:
//   wal_partial / wal_after        : WAL 追加写一半 / 全量写完未 Sync 被杀
//                                    （装填先于开库，首键即被杀，确认清单为空）
//   sst_partial / sst_after        : SST 建表写一半 / 全量写完被杀（孤儿表）
//   manifest_partial / manifest_after : MANIFEST 记录写一半 / 全量未 Sync 被杀
//   current_before / current_after : CURRENT 原子切换前 / 后被杀
//   wal_budget_confirmed           : CAS 预算模式 Put 返回后立即进程退出，确认写必须保留
//
// B17 扩展（21 组合）:
//   checkpoint_tmp_partial / checkpoint_tmp_after : 检查点 tmp 物化中途被杀
//   checkpoint_publish_before / checkpoint_publish_after : 检查点发布 rename 前/后
//   wal_reset_create_partial / wal_reset_create_after : WAL Reset kCreate 记录窗口
//   manifest_repair_backup_partial / manifest_repair_backup_sync : 修复备份窗口
//                                    （两段式: 造尾部半写 → 修复中途二次崩溃）
//   compaction_output_partial      : 归并输出建表写一半被杀（后台/前台先建者
//                                    命中，孤儿输出；装填先于第二张 L0 落盘）
//   double_crash                   : 驱动编排二次崩溃（manifest_partial 修复后
//                                    立刻 wal_after，验证恢复路径的可重入性）
//
// 用法: lsm_crash_test <worker_exe 路径> [case 号 1..21]
//   CTest 注册为 add_test(NAME crash COMMAND lsm_crash_test
//   $<TARGET_FILE:lsm_crash_worker>)；不传 case 号则二十一模式全跑。
// 注意事项: 每模式独立目录 temp/lsm_crash_tests/<mode>；驱动先建空库。
//   tracked WAL bootstrap 后 MANIFEST 初始计数为 3（快照、文件号预留、
//   generation 创建）；worker 以 reservation=1 确定性追加，current_* 阈值为24。
//   子进程退出码必须为 3（按计划被杀）。PL-D7 结果分类: 0/1/2/4/5=FIXTURE_FAIL
//   （注入未命中/worker 错误/看门狗/夹具断言失败），-1=ENV_FAIL（启动/等待失败），
//   其他=INDETERMINATE；未到达注入点时恢复校验不执行，结局 INCOMPLETE。
//   到达注入点后的契约违例（丢键/撕裂/拒开/续写失败）=PRODUCT_FAIL。
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <set>
#include <string>
#include <utility>
#include <vector>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <sys/wait.h>
#include <unistd.h>
#endif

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

    // PL-D7: 崩溃矩阵结果分类——把"产品缺陷"与"夹具/环境问题"严格分开，
    // 避免把注入未命中、子进程启动失败误判为引擎正确性问题。
    //   PRODUCT_FAIL   产品缺陷：确认键丢失/撕裂值/拒开/续写失败等引擎契约违例
    //   FIXTURE_FAIL   夹具失败：注入未命中(exit 0)、撕裂写断言不成立(exit 5)、
    //                  worker 自身错误(exit 1/2)、看门狗超时(exit 4)
    //   ENV_FAIL       环境失败：子进程无法启动/等待失败(exit -1)
    //   INDETERMINATE  不可判定：子进程以未定义退出码结束（外部干预/异常崩溃）
    //   INCOMPLETE     未完成：现场不可信（未到达注入点），恢复校验未执行
    enum class CrashOutcome {
        kPass, kProductFail, kFixtureFail, kEnvFail, kIndeterminate, kIncomplete
    };

    const char* OutcomeName(CrashOutcome o) {
        switch (o) {
            case CrashOutcome::kPass: return "PASS";
            case CrashOutcome::kProductFail: return "PRODUCT_FAIL";
            case CrashOutcome::kFixtureFail: return "FIXTURE_FAIL";
            case CrashOutcome::kEnvFail: return "ENV_FAIL";
            case CrashOutcome::kIndeterminate: return "INDETERMINATE";
            case CrashOutcome::kIncomplete: return "INCOMPLETE";
        }
        return "UNKNOWN";
    }

    // 功能: 按子进程退出码做第一级分类（与 crash_worker.cpp 退出码契约一致）。
    // 返回 true=现场可信（exit 3，按计划在注入点被杀），可继续恢复校验。
    bool ClassifyWorkerExit(const std::string& mode, int code, CrashOutcome* outcome) {
        switch (code) {
            case 3:
                *outcome = CrashOutcome::kPass;
                return true;
            case 0:   // 注入未命中：装填/阈值布置错误
            case 1:   // worker 参数/写库错误
            case 2:   // worker 打开库异常
            case 4:   // worker 看门狗超时
            case 5:   // PL-D7 注入夹具断言失败（字节变化/目标存在预检）
                *outcome = CrashOutcome::kFixtureFail;
                break;
            case -1:  // 子进程启动/等待失败
                *outcome = CrashOutcome::kEnvFail;
                break;
            default:
                *outcome = CrashOutcome::kIndeterminate;
                break;
        }
        std::printf("[ FAIL ] %s 子进程未按计划被杀(exit=%d) → %s\n",
            mode.c_str(), code, OutcomeName(*outcome));
        std::fflush(stdout);
        ++g_failures;
        return false;
    }

    // 功能: 测试数据根目录；LSM_TEST_DB_ROOT 优先（原生文件系统）。
    fs::path Root() {
        const char* configured = std::getenv("LSM_TEST_DB_ROOT");
        fs::path root = configured ? fs::path(configured)
            : fs::temp_directory_path() / "lsm_crash_tests";
        fs::create_directories(root);
        return root;
    }

    // 与 crash_worker.cpp 逐字一致的键/值编码（两侧独立实现同一格式）。
    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // 功能: 建一个空库（构造+析构）。必须与 worker 一样使用 reservation=1：
    // 初始 MANIFEST 包含快照、文件号预留和 tracked WAL generation 创建记录；
    // worker 后续每次 WAL/SST 文件取号都产生确定的预留记录。
    // 不写任何键——确认协议只属于 worker 进程。
    void BootstrapEmptyDb(const fs::path& dir) {
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 1;
        lsm::DB db(opt);   // 构造即建 CURRENT/MANIFEST/LOCK；析构无数据可刷
    }

    // 功能: 读取 side_file 中全部已确认键号（每行一个十进制整数）。
    std::set<int> ReadConfirmed(const fs::path& side) {
        std::set<int> ids;
        std::ifstream in(side);
        int i = 0;
        while (in >> i) ids.insert(i);
        return ids;
    }

#ifdef _WIN32
    // 功能: UTF-8 → UTF-16（CreateProcessW 需要宽字符命令行）。
    std::wstring ToWide(const std::string& s) {
        if (s.empty()) return std::wstring();
        const int n = MultiByteToWideChar(CP_UTF8, 0, s.c_str(),
            static_cast<int>(s.size()), nullptr, 0);
        std::wstring w(static_cast<size_t>(n), L'\0');
        MultiByteToWideChar(CP_UTF8, 0, s.c_str(),
            static_cast<int>(s.size()), w.data(), n);
        return w;
    }

    // 功能: 以子进程方式运行 worker 并等待结束，返回退出码。
    // 原理: CREATE_NO_WINDOW 避免弹窗；stdout/stderr 句柄继承——worker 的
    //       stderr 审计行（无缓冲）在 _Exit 前必达，ctest 输出可见注入点。
    // 返回: 子进程退出码；启动失败或超时返回 -1（驱动判失败）。
    int RunWorker(const fs::path& exe, const fs::path& dir,
        const std::string& mode, const fs::path& side) {
        std::wstring cmd = L"\"" + ToWide(exe.generic_string()) + L"\" \"" +
            ToWide(dir.generic_string()) + L"\" " + ToWide(mode) + L" \"" +
            ToWide(side.generic_string()) + L"\"";
        std::vector<wchar_t> mutable_cmd(cmd.begin(), cmd.end());
        mutable_cmd.push_back(L'\0');   // CreateProcessW 可能改写命令行缓冲

        STARTUPINFOW si{};
        si.cb = sizeof(si);
        PROCESS_INFORMATION pi{};
        const BOOL ok = CreateProcessW(
            nullptr, mutable_cmd.data(), nullptr, nullptr,
            TRUE,                  // 继承 stdout/stderr 句柄
            CREATE_NO_WINDOW, nullptr, nullptr, &si, &pi);
        if (!ok) {
            std::fprintf(stderr, "[crash-test] CreateProcess failed: %lu\n",
                GetLastError());
            return -1;
        }
        // 上限 120s：worker 只做十几次小 I/O，正常毫秒级完成；超时视为挂死。
        const DWORD wait = WaitForSingleObject(pi.hProcess, 120000);
        DWORD code = static_cast<DWORD>(-1);
        if (wait == WAIT_OBJECT_0) {
            GetExitCodeProcess(pi.hProcess, &code);
        } else {
            TerminateProcess(pi.hProcess, 99);   // 超时兜底：杀掉挂死子进程
        }
        CloseHandle(pi.hThread);
        CloseHandle(pi.hProcess);
        return wait == WAIT_OBJECT_0 ? static_cast<int>(code) : -1;
    }
#else
    // POSIX 备用分支（Linux 基线启用后使用）：fork + execv，语义与 Windows 对齐。
    int RunWorker(const fs::path& exe, const fs::path& dir,
        const std::string& mode, const fs::path& side) {
        const pid_t pid = fork();
        if (pid < 0) return -1;
        if (pid == 0) {
            const std::string e = exe.generic_string();
            const std::string d = dir.generic_string();
            const std::string s = side.generic_string();
            char* argv[] = { const_cast<char*>(e.c_str()),
                const_cast<char*>(d.c_str()), const_cast<char*>(mode.c_str()),
                const_cast<char*>(s.c_str()), nullptr };
            execv(e.c_str(), argv);
            _exit(127);   // exec 失败
        }
        int status = 0;
        if (waitpid(pid, &status, 0) < 0) return -1;
        return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    }
#endif

    // ------------------------------------------------------------------------
    // 单模式全流程: 建空库 → 子进程崩溃 → 重开校验 → 续写再重开。
    // ------------------------------------------------------------------------
    CrashOutcome RunCase(const fs::path& worker_exe, const std::string& mode) {
        Step(("崩溃模式: " + mode).c_str());
        const fs::path dir = Root() / mode;
        const fs::path side = Root() / (mode + "_side.txt");
        fs::remove_all(dir);
        fs::remove(side);

        // ① 预建空库（MANIFEST=1 条快照；LOCK 随析构释放，worker 可正常取锁）。
        BootstrapEmptyDb(dir);

        // ② 拉起崩溃子进程；退出码必须为 3（在装填的注入点被杀）。
        //    PL-D7: 非 3 退出按 FIXTURE_FAIL/ENV_FAIL/INDETERMINATE 分类，
        //    现场不可信→结局 INCOMPLETE（恢复校验未执行），不再笼统判产品失败。
        const int code = RunWorker(worker_exe, dir, mode, side);
        char buf[160];
        CrashOutcome outcome = CrashOutcome::kIncomplete;
        if (!ClassifyWorkerExit(mode, code, &outcome)) return outcome;
        std::snprintf(buf, sizeof(buf), "%s 子进程按计划在注入点被杀(exit=3)",
            mode.c_str());
        Check(true, buf);
        outcome = CrashOutcome::kPass;   // 后续任何契约违例将其降为 PRODUCT_FAIL

        // ③ 读取确认清单。wal_* 模式首键写到一半即被杀，确认清单为空属预期
        //    （校验口径=库可开、无撕裂、可续写）；其余模式至少 3 键。
        const std::set<int> confirmed = ReadConfirmed(side);
        const bool wal_mode = (mode == "wal_partial" || mode == "wal_after");
        if (wal_mode) {
            std::snprintf(buf, sizeof(buf), "%s 确认清单为空(首键未确认即被杀)",
                mode.c_str());
            Check(confirmed.empty(), buf);
            if (!confirmed.empty()) outcome = CrashOutcome::kProductFail;
        } else {
            std::snprintf(buf, sizeof(buf), "%s 确认清单非空(%zu 键)",
                mode.c_str(), confirmed.size());
            Check(!confirmed.empty(), buf);
            if (confirmed.empty()) outcome = CrashOutcome::kProductFail;
        }

        // ④ 默认策略重开（WAL tolerate / MANIFEST strict）——恢复鲁棒性核心断言。
        //    WAL 尾部半写: tolerate 截断重放，确认键（已 fsync 的前缀）零丢失。
        //    SST 中途崩溃: 表未提交元数据，Recover 按孤儿清理，数据仍在 WAL。
        //    CURRENT 切换前/后: 要么指旧 MANIFEST（新文件成孤儿被清理）要么指
        //    新 MANIFEST（已完整落盘），两种结局都自洽。
        //    ★ manifest_partial 是唯一允许"拒开"的模式：写一半的字节已到达
        //    OS（进程崩溃≠掉电，未 Sync 的完整写入仍在页缓存），strict 对
        //    尾部半写按 B.5 契约拒开。此时换 truncate-tail 抢救（备份+截断），
        //    确认键必须完好——"库仍可救活"是本模式的验收口径。
        //    manifest_after 全量写入未 Sync：记录完整（CRC 通过），strict 可开。
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;   // 严格每批 fsync（库默认已改预算 10ms）
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 1;
        opt.manifest_compaction_records = 3;
        opt.manifest_compaction_bytes = 0;

        // wal_reset_create_partial 同口径：kCreate 记录写一半是 MANIFEST
        // 尾部半写，strict 拒开属预期，truncate-tail 抢救后确认键必须完好。
        const bool manifest_partial =
            (mode == "manifest_partial" || mode == "wal_reset_create_partial");
        bool opened = false;
        std::unique_ptr<lsm::DB> db;
        try {
            db = std::make_unique<lsm::DB>(opt);
            opened = true;
        } catch (const std::exception& e) {
            std::printf("[ .... ] %s 默认策略拒开: %s\n", mode.c_str(), e.what());
            std::fflush(stdout);
        }
        if (!opened && manifest_partial) {
            // strict 拒开属预期结局：换 truncate-tail 抢救（备份+截断尾部半写），
            // 确认键必须完好——这是"库仍可救活"的验收口径。
            opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kTruncateTail;
            try {
                db = std::make_unique<lsm::DB>(opt);
                opened = true;
            } catch (const std::exception& e) {
                std::printf("[ .... ] %s truncate-tail 仍拒开: %s\n",
                    mode.c_str(), e.what());
                std::fflush(stdout);
            }
        }
        std::snprintf(buf, sizeof(buf), "%s 崩溃后重开成功", mode.c_str());
        Check(opened, buf);
        if (!opened) return CrashOutcome::kProductFail;

        // ⑤ 确认零丢失：side_file 全部键可见且值正确。
        std::string got;
        bool all_ok = true;
        for (int i : confirmed) {
            auto st = db->Get(Key(i), &got);
            if (!st.ok() || got != Val(i)) {
                std::printf("[ .... ] %s 确认键丢失/损坏: %s -> %s\n",
                    mode.c_str(), Key(i).c_str(), st.ToString().c_str());
                all_ok = false;
                break;
            }
        }
        std::snprintf(buf, sizeof(buf), "%s 全部确认键可见且值正确", mode.c_str());
        Check(all_ok, buf);
        if (!all_ok) outcome = CrashOutcome::kProductFail;

        // ⑥ 无撕裂污染：worker 键域 0..11 中未确认的键要么 NotFound 要么完整值。
        bool clean = true;
        for (int i = 0; i < 12; ++i) {
            if (confirmed.count(i)) continue;
            auto st = db->Get(Key(i), &got);
            if (st.ok() && got != Val(i)) { clean = false; break; }
            if (!st.ok() && !st.IsNotFound()) { clean = false; break; }
        }
        std::snprintf(buf, sizeof(buf), "%s 未确认键无撕裂值", mode.c_str());
        Check(clean, buf);
        if (!clean) outcome = CrashOutcome::kProductFail;

        // ⑦ 库仍可用：续写新键 + Flush + 析构，再次重开校验新旧数据都在。
        const lsm::Status post_crash_put =
            db->Put("after-crash-key", "after-crash-value");
        const lsm::Status post_crash_flush =
            post_crash_put.ok() ? db->Flush() : post_crash_put;
        if (!post_crash_put.ok())
            std::printf("[ INFO ] %s post-crash Put failed: %s\\n",
                mode.c_str(), post_crash_put.ToString().c_str());
        else if (!post_crash_flush.ok())
            std::printf("[ INFO ] %s post-crash Flush failed: %s\\n",
                mode.c_str(), post_crash_flush.ToString().c_str());
        const bool writable = post_crash_put.ok() && post_crash_flush.ok();
        std::snprintf(buf, sizeof(buf), "%s 崩溃后可续写并 Flush", mode.c_str());
        Check(writable, buf);
        if (!writable) outcome = CrashOutcome::kProductFail;
        db.reset();

        bool reopen_ok = false;
        try {
            lsm::DB again(opt);
            std::string v;
            reopen_ok = again.Get("after-crash-key", &v).ok() &&
                v == "after-crash-value";
            for (int i : confirmed) {
                if (!again.Get(Key(i), &v).ok() || v != Val(i)) {
                    reopen_ok = false;
                    break;
                }
            }
        } catch (const std::exception&) {
            reopen_ok = false;
        }
        std::snprintf(buf, sizeof(buf), "%s 续写后再重开数据无损", mode.c_str());
        Check(reopen_ok, buf);
        if (!reopen_ok) outcome = CrashOutcome::kProductFail;
        std::printf("[ .... ] %s 结局分类: %s\n", mode.c_str(), OutcomeName(outcome));
        std::fflush(stdout);
        return outcome;
    }

    // ------------------------------------------------------------------------
    // B17 辅助: 检查点读回校验——OpenReadOnly 独立打开检查点，确认键全部
    // 可见且值正确（检查点自足性：与主库后续写删/归并互不影响）。
    // ------------------------------------------------------------------------
    bool VerifyCheckpointKeys(const fs::path& ckpt, const std::set<int>& confirmed,
        const char* label) {
        char buf[192];
        bool ok = true;
        try {
            lsm::Options opt;
            opt.db_path = ckpt.generic_string();
            auto ro = lsm::DB::OpenReadOnly(opt);
            if (!ro) {
                ok = false;
            } else {
                std::string v;
                for (int i : confirmed) {
                    auto st = ro->Get(Key(i), &v);
                    if (!st.ok() || v != Val(i)) { ok = false; break; }
                }
            }
        } catch (const std::exception& e) {
            std::printf("[ .... ] %s 检查点打开异常: %s\n", label, e.what());
            ok = false;
        }
        std::snprintf(buf, sizeof(buf), "%s 检查点独立打开且确认键完整", label);
        Check(ok, buf);
        return ok;
    }

    // 功能: 清理崩溃残留的检查点 tmp（测试自产夹具物，驱动确认后整体移除，
    // 对应库契约"调用方确认后清理再重试"）。
    void RemoveCheckpointTmp(const fs::path& ckpt) {
        std::error_code ec;
        fs::remove_all(ckpt.generic_string() + ".tmp", ec);
    }

    // ------------------------------------------------------------------------
    // B17: checkpoint_tmp_partial / checkpoint_tmp_after——检查点构建中途。
    // 契约: 目标目录不可见半成品（tmp 残留）；残留 tmp 使重试 fail-closed；
    // 调用方清理 tmp 后重试成功；主库确认键零丢失、可续写。
    // ------------------------------------------------------------------------
    CrashOutcome RunCheckpointTmpCase(const fs::path& worker_exe, const std::string& mode) {
        Step(("崩溃模式: " + mode).c_str());
        const fs::path dir = Root() / mode;
        const fs::path side = Root() / (mode + "_side.txt");
        const fs::path ckpt = fs::path(dir.generic_string() + "-ckpt");
        fs::remove_all(dir);
        fs::remove(side);
        std::error_code ec;
        fs::remove_all(ckpt, ec);
        RemoveCheckpointTmp(ckpt);
        BootstrapEmptyDb(dir);

        CrashOutcome outcome = CrashOutcome::kIncomplete;
        const int code = RunWorker(worker_exe, dir, mode, side);
        if (!ClassifyWorkerExit(mode, code, &outcome)) return outcome;
        outcome = CrashOutcome::kPass;
        const std::set<int> confirmed = ReadConfirmed(side);
        Check(confirmed.size() == 3, "checkpoint_tmp 确认清单为 3 键");
        if (confirmed.size() != 3) outcome = CrashOutcome::kProductFail;

        // 现场断言: 目标目录不存在（原子发布前不可见），tmp 存在且非空。
        const bool target_absent = !fs::exists(ckpt);
        Check(target_absent, "checkpoint_tmp 目标目录未提前可见");
        if (!target_absent) outcome = CrashOutcome::kProductFail;
        bool tmp_nonempty = false;
        if (fs::exists(ckpt.generic_string() + ".tmp")) {
            for (const auto& entry :
                fs::directory_iterator(ckpt.generic_string() + ".tmp")) {
                (void)entry; tmp_nonempty = true; break;
            }
        }
        Check(tmp_nonempty, "checkpoint_tmp 半成品残留在 tmp 内");
        if (!tmp_nonempty) outcome = CrashOutcome::kProductFail;

        // 主库标准校验（默认策略重开 + 确认零丢失 + 无撕裂 + 续写再重开）。
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;
            opt.memtable_bytes = 64ull * 1024 * 1024;
            opt.file_number_reservation_size = 1;
            bool opened = false;
            std::unique_ptr<lsm::DB> db;
            try { db = std::make_unique<lsm::DB>(opt); opened = true; }
            catch (const std::exception& e) {
                std::printf("[ .... ] %s 主库拒开: %s\n", mode.c_str(), e.what());
            }
            Check(opened, "checkpoint_tmp 主库崩溃后重开成功");
            if (!opened) return CrashOutcome::kProductFail;
            std::string v;
            bool keys_ok = true;
            for (int i : confirmed) {
                auto st = db->Get(Key(i), &v);
                if (!st.ok() || v != Val(i)) { keys_ok = false; break; }
            }
            Check(keys_ok, "checkpoint_tmp 主库确认键零丢失");
            if (!keys_ok) outcome = CrashOutcome::kProductFail;

            // fail-closed 契约: 残留 tmp 未清理时重试必须被拒绝。
            const lsm::Status stale = db->CreateCheckpoint(ckpt.generic_string());
            const bool fail_closed = !stale.ok() &&
                stale.ToString().find("stale checkpoint temporary directory") !=
                std::string::npos;
            Check(fail_closed, "checkpoint_tmp 残留 tmp 使重试 fail-closed 拒绝");
            if (!fail_closed) outcome = CrashOutcome::kProductFail;

            // 调用方确认清理 tmp 后重试成功，检查点独立可读。
            RemoveCheckpointTmp(ckpt);
            const lsm::Status retry = db->CreateCheckpoint(ckpt.generic_string());
            Check(retry.ok(), "checkpoint_tmp 清理 tmp 后重试成功");
            if (!retry.ok()) {
                std::printf("[ .... ] %s 重试失败: %s\n", mode.c_str(),
                    retry.ToString().c_str());
                outcome = CrashOutcome::kProductFail;
            } else if (!VerifyCheckpointKeys(ckpt, confirmed, mode.c_str())) {
                outcome = CrashOutcome::kProductFail;
            }

            // 主库仍可续写。
            const bool writable = db->Put("after-crash-key", "after-crash-value").ok()
                && db->Flush().ok();
            Check(writable, "checkpoint_tmp 主库可续写并 Flush");
            if (!writable) outcome = CrashOutcome::kProductFail;
        }
        std::printf("[ .... ] %s 结局分类: %s\n", mode.c_str(), OutcomeName(outcome));
        std::fflush(stdout);
        return outcome;
    }

    // ------------------------------------------------------------------------
    // B17: checkpoint_publish_before / checkpoint_publish_after——发布 rename。
    // before: tmp 完整但目标不可见，清 tmp 重试成功；after: 目标已是完整
    // 检查点（rename 成功即发布），独立可读，主库不受影响。
    // ------------------------------------------------------------------------
    CrashOutcome RunCheckpointPublishCase(const fs::path& worker_exe,
        const std::string& mode) {
        Step(("崩溃模式: " + mode).c_str());
        const fs::path dir = Root() / mode;
        const fs::path side = Root() / (mode + "_side.txt");
        const fs::path ckpt = fs::path(dir.generic_string() + "-ckpt");
        fs::remove_all(dir);
        fs::remove(side);
        std::error_code ec;
        fs::remove_all(ckpt, ec);
        RemoveCheckpointTmp(ckpt);
        BootstrapEmptyDb(dir);

        CrashOutcome outcome = CrashOutcome::kIncomplete;
        const int code = RunWorker(worker_exe, dir, mode, side);
        if (!ClassifyWorkerExit(mode, code, &outcome)) return outcome;
        outcome = CrashOutcome::kPass;
        const std::set<int> confirmed = ReadConfirmed(side);
        Check(confirmed.size() == 3, "checkpoint_publish 确认清单为 3 键");
        if (confirmed.size() != 3) outcome = CrashOutcome::kProductFail;

        const bool before = (mode == "checkpoint_publish_before");
        if (before) {
            const bool target_absent = !fs::exists(ckpt);
            const bool tmp_present = fs::exists(ckpt.generic_string() + ".tmp");
            Check(target_absent && tmp_present,
                "checkpoint_publish_before 目标不可见且 tmp 完整残留");
            if (!target_absent || !tmp_present) outcome = CrashOutcome::kProductFail;
        } else {
            const bool target_present = fs::exists(ckpt);
            const bool tmp_absent = !fs::exists(ckpt.generic_string() + ".tmp");
            Check(target_present && tmp_absent,
                "checkpoint_publish_after 目标已发布且 tmp 消失");
            if (!target_present || !tmp_absent) outcome = CrashOutcome::kProductFail;
            if (target_present &&
                !VerifyCheckpointKeys(ckpt, confirmed, mode.c_str()))
                outcome = CrashOutcome::kProductFail;
        }

        // 主库标准校验 + before 分支清理 tmp 后重试。
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;
            opt.memtable_bytes = 64ull * 1024 * 1024;
            opt.file_number_reservation_size = 1;
            bool opened = false;
            std::unique_ptr<lsm::DB> db;
            try { db = std::make_unique<lsm::DB>(opt); opened = true; }
            catch (const std::exception& e) {
                std::printf("[ .... ] %s 主库拒开: %s\n", mode.c_str(), e.what());
            }
            Check(opened, "checkpoint_publish 主库崩溃后重开成功");
            if (!opened) return CrashOutcome::kProductFail;
            std::string v;
            bool keys_ok = true;
            for (int i : confirmed) {
                auto st = db->Get(Key(i), &v);
                if (!st.ok() || v != Val(i)) { keys_ok = false; break; }
            }
            Check(keys_ok, "checkpoint_publish 主库确认键零丢失");
            if (!keys_ok) outcome = CrashOutcome::kProductFail;

            if (before) {
                RemoveCheckpointTmp(ckpt);
                const lsm::Status retry = db->CreateCheckpoint(ckpt.generic_string());
                Check(retry.ok(), "checkpoint_publish_before 清理 tmp 后重试成功");
                if (!retry.ok()) outcome = CrashOutcome::kProductFail;
                else if (!VerifyCheckpointKeys(ckpt, confirmed, mode.c_str()))
                    outcome = CrashOutcome::kProductFail;
            }
            const bool writable = db->Put("after-crash-key", "after-crash-value").ok()
                && db->Flush().ok();
            Check(writable, "checkpoint_publish 主库可续写并 Flush");
            if (!writable) outcome = CrashOutcome::kProductFail;
        }
        std::printf("[ .... ] %s 结局分类: %s\n", mode.c_str(), OutcomeName(outcome));
        std::fflush(stdout);
        return outcome;
    }

    // ------------------------------------------------------------------------
    // B17: manifest_repair_backup_partial / manifest_repair_backup_sync——
    // 两段式修复窗口崩溃。①worker 造 MANIFEST 尾部半写(exit 3)；②worker
    // 以 kTruncateTail 重开，在备份 Append/Sync 窗口被杀(exit 3)——原
    // MANIFEST 未截断；③驱动无注入 kTruncateTail 重开：修复必须成功
    // （备份文件已存在时 CREATE_ALWAYS/O_TRUNC 清空重建），确认键完好，
    // 取证备份保留，续写后再重开无损。
    // ------------------------------------------------------------------------
    CrashOutcome RunManifestRepairCase(const fs::path& worker_exe,
        const std::string& mode) {
        Step(("崩溃模式: " + mode).c_str());
        const fs::path dir = Root() / mode;
        const fs::path side = Root() / (mode + "_side.txt");
        fs::remove_all(dir);
        fs::remove(side);
        BootstrapEmptyDb(dir);

        CrashOutcome outcome = CrashOutcome::kIncomplete;
        // 阶段一: 制造尾部半写（worker 内部与 manifest_partial 同构）。
        int code = RunWorker(worker_exe, dir, mode, side);
        if (!ClassifyWorkerExit(mode + "(stage1)", code, &outcome)) return outcome;
        // 阶段二: 修复窗口内被杀（mode 带 _stage2 后缀由 worker 分发）。
        code = RunWorker(worker_exe, dir, mode + "_stage2", side);
        if (!ClassifyWorkerExit(mode + "(stage2)", code, &outcome)) return outcome;
        outcome = CrashOutcome::kPass;
        const std::set<int> confirmed = ReadConfirmed(side);
        Check(confirmed.size() == 3, "manifest_repair 确认清单为 3 键");
        if (confirmed.size() != 3) outcome = CrashOutcome::kProductFail;

        // 阶段三: 无注入 truncate-tail 重试——修复必须成功。
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 1;
        opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kTruncateTail;
        bool opened = false;
        std::unique_ptr<lsm::DB> db;
        try { db = std::make_unique<lsm::DB>(opt); opened = true; }
        catch (const std::exception& e) {
            std::printf("[ .... ] %s 修复重试拒开: %s\n", mode.c_str(), e.what());
        }
        Check(opened, "manifest_repair 修复窗口崩溃后重试修复成功");
        if (!opened) return CrashOutcome::kProductFail;

        std::string v;
        bool keys_ok = true;
        for (int i : confirmed) {
            auto st = db->Get(Key(i), &v);
            if (!st.ok() || v != Val(i)) { keys_ok = false; break; }
        }
        Check(keys_ok, "manifest_repair 确认键零丢失");
        if (!keys_ok) outcome = CrashOutcome::kProductFail;

        // 取证材料: .corrupt-bak 必须存在（修复前原始字节备份）。
        bool backup_present = false;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.path().filename().generic_string().find(".corrupt-bak") !=
                std::string::npos) { backup_present = true; break; }
        }
        Check(backup_present, "manifest_repair 取证备份 .corrupt-bak 保留");
        if (!backup_present) outcome = CrashOutcome::kProductFail;

        const bool writable = db->Put("after-crash-key", "after-crash-value").ok()
            && db->Flush().ok();
        Check(writable, "manifest_repair 修复后可续写并 Flush");
        if (!writable) outcome = CrashOutcome::kProductFail;
        db.reset();
        bool reopen_ok = false;
        try {
            lsm::DB again(opt);
            reopen_ok = again.Get("after-crash-key", &v).ok() &&
                v == "after-crash-value";
            for (int i : confirmed) {
                if (!again.Get(Key(i), &v).ok() || v != Val(i)) {
                    reopen_ok = false; break;
                }
            }
        } catch (const std::exception&) { reopen_ok = false; }
        Check(reopen_ok, "manifest_repair 续写后再重开数据无损");
        if (!reopen_ok) outcome = CrashOutcome::kProductFail;
        std::printf("[ .... ] %s 结局分类: %s\n", mode.c_str(), OutcomeName(outcome));
        std::fflush(stdout);
        return outcome;
    }

    // ------------------------------------------------------------------------
    // B17: double_crash——二次崩溃（驱动编排，无独立 worker 模式）。
    // ①manifest_partial 造尾部半写 → ②kTruncateTail 重开修复+验 3 键+析构
    // → ③wal_after 在修复后的库上再次崩溃（首键全量未 Sync 被杀，不增确认
    // 键）→ ④默认 strict 重开：修复成果与确认键必须完好、无撕裂、可续写。
    // 验证恢复路径的可重入性：一次崩溃的修复产物能安全承受下一次崩溃。
    // ------------------------------------------------------------------------
    CrashOutcome RunDoubleCrashCase(const fs::path& worker_exe) {
        const std::string mode = "double_crash";
        Step(("崩溃模式: " + mode).c_str());
        const fs::path dir = Root() / mode;
        const fs::path side = Root() / (mode + "_side.txt");
        fs::remove_all(dir);
        fs::remove(side);
        BootstrapEmptyDb(dir);

        CrashOutcome outcome = CrashOutcome::kIncomplete;
        // 第一次崩溃: MANIFEST 尾部半写。
        int code = RunWorker(worker_exe, dir, "manifest_partial", side);
        if (!ClassifyWorkerExit(mode + "(crash1)", code, &outcome)) return outcome;
        const std::set<int> confirmed = ReadConfirmed(side);
        Check(confirmed.size() == 3, "double_crash 第一次崩溃确认 3 键");
        if (confirmed.size() != 3) outcome = CrashOutcome::kProductFail;

        // 修复: truncate-tail 重开（strict 拒开属预期，直接走抢救口径）。
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = true;
        opt.wal_sync_interval_us = 0;
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.file_number_reservation_size = 1;
        opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kTruncateTail;
        {
            bool repaired = false;
            std::string v;
            try {
                lsm::DB db(opt);
                repaired = true;
                for (int i : confirmed) {
                    auto st = db.Get(Key(i), &v);
                    if (!st.ok() || v != Val(i)) { repaired = false; break; }
                }
            } catch (const std::exception& e) {
                std::printf("[ .... ] double_crash 修复拒开: %s\n", e.what());
            }
            Check(repaired, "double_crash 第一次崩溃修复成功且确认键完好");
            if (!repaired) return CrashOutcome::kProductFail;
        }

        // 第二次崩溃: 修复后的库上 WAL 全量未 Sync 被杀（wal_after 首键
        // 未确认，不改变确认清单）。
        code = RunWorker(worker_exe, dir, "wal_after", side);
        if (!ClassifyWorkerExit(mode + "(crash2)", code, &outcome)) return outcome;
        outcome = CrashOutcome::kPass;
        const std::set<int> confirmed2 = ReadConfirmed(side);
        Check(confirmed2 == confirmed, "double_crash 第二次崩溃未增确认键");
        if (confirmed2 != confirmed) outcome = CrashOutcome::kProductFail;

        // 默认 strict 重开: WAL tolerate 截断未 Sync 尾部，MANIFEST 已修复
        // 完整（无半写），strict 必须可开。
        lsm::Options strict_opt = opt;
        strict_opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kStrict;
        bool opened = false;
        std::unique_ptr<lsm::DB> db;
        try { db = std::make_unique<lsm::DB>(strict_opt); opened = true; }
        catch (const std::exception& e) {
            std::printf("[ .... ] double_crash 二次崩溃后拒开: %s\n", e.what());
        }
        Check(opened, "double_crash 二次崩溃后默认策略重开成功");
        if (!opened) return CrashOutcome::kProductFail;
        std::string v;
        bool keys_ok = true;
        for (int i : confirmed) {
            auto st = db->Get(Key(i), &v);
            if (!st.ok() || v != Val(i)) { keys_ok = false; break; }
        }
        Check(keys_ok, "double_crash 确认键历经两次崩溃零丢失");
        if (!keys_ok) outcome = CrashOutcome::kProductFail;
        bool clean = true;
        for (int i = 0; i < 12; ++i) {
            if (confirmed.count(i)) continue;
            auto st = db->Get(Key(i), &v);
            if (st.ok() && v != Val(i)) { clean = false; break; }
            if (!st.ok() && !st.IsNotFound()) { clean = false; break; }
        }
        Check(clean, "double_crash 未确认键无撕裂值");
        if (!clean) outcome = CrashOutcome::kProductFail;
        const bool writable = db->Put("after-crash-key", "after-crash-value").ok()
            && db->Flush().ok();
        Check(writable, "double_crash 二次崩溃后可续写并 Flush");
        if (!writable) outcome = CrashOutcome::kProductFail;
        db.reset();
        bool reopen_ok = false;
        try {
            lsm::DB again(strict_opt);
            reopen_ok = again.Get("after-crash-key", &v).ok() &&
                v == "after-crash-value";
            for (int i : confirmed) {
                if (!again.Get(Key(i), &v).ok() || v != Val(i)) {
                    reopen_ok = false; break;
                }
            }
        } catch (const std::exception&) { reopen_ok = false; }
        Check(reopen_ok, "double_crash 续写后再重开数据无损");
        if (!reopen_ok) outcome = CrashOutcome::kProductFail;
        std::printf("[ .... ] %s 结局分类: %s\n", mode.c_str(), OutcomeName(outcome));
        std::fflush(stdout);
        return outcome;
    }

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr,
            "usage: lsm_crash_test <worker_exe> [case 1..21]\n");
        return 1;
    }
    const fs::path worker_exe = fs::path(argv[1]);
    if (!fs::exists(worker_exe)) {
        std::fprintf(stderr, "[crash-test] worker exe not found: %s\n",
            worker_exe.generic_string().c_str());
        return 1;
    }

    // 二十一模式固定顺序（与 crash_worker.cpp 的 mode 字符串一一对应；
    // double_crash 由驱动编排两次既有 worker 模式，无独立 worker 入口）。
    const std::vector<std::string> modes = {
        "wal_partial", "wal_after", "wal_budget_confirmed",
        "sst_partial", "sst_after",
        "manifest_partial", "manifest_after",
        "current_before", "current_after",
        "seq_compact", "seq_rotate",
        // B17 扩展:
        "checkpoint_tmp_partial", "checkpoint_tmp_after",
        "checkpoint_publish_before", "checkpoint_publish_after",
        "wal_reset_create_partial", "wal_reset_create_after",
        "manifest_repair_backup_partial", "manifest_repair_backup_sync",
        "compaction_output_partial",
        "double_crash",
    };

    // PL-D7: 逐模式结局汇总——PRODUCT_FAIL/FIXTURE_FAIL/ENV_FAIL 等分类
    // 与检查失败计数并列输出，便于把引擎缺陷与夹具/环境问题分开归因。
    // B17: 专用流程分发——检查点/修复窗口/二次崩溃有独立的现场断言，
    // 其余模式走通用 RunCase（建库→崩溃→重开→确认零丢失→续写再重开）。
    auto RunOne = [&](const std::string& mode) -> CrashOutcome {
        if (mode == "checkpoint_tmp_partial" || mode == "checkpoint_tmp_after")
            return RunCheckpointTmpCase(worker_exe, mode);
        if (mode == "checkpoint_publish_before" || mode == "checkpoint_publish_after")
            return RunCheckpointPublishCase(worker_exe, mode);
        if (mode == "manifest_repair_backup_partial" || mode == "manifest_repair_backup_sync")
            return RunManifestRepairCase(worker_exe, mode);
        if (mode == "double_crash")
            return RunDoubleCrashCase(worker_exe);
        return RunCase(worker_exe, mode);
    };

    std::vector<std::pair<std::string, CrashOutcome>> outcomes;
    if (argc >= 3) {
        const int idx = std::atoi(argv[2]);
        if (idx < 1 || idx > static_cast<int>(modes.size())) {
            std::fprintf(stderr, "[crash-test] case out of range: %d\n", idx);
            return 1;
        }
        const std::string& mode = modes[static_cast<size_t>(idx - 1)];
        outcomes.emplace_back(mode, RunOne(mode));
    } else {
        for (const auto& mode : modes)
            outcomes.emplace_back(mode, RunOne(mode));
    }

    for (const auto& entry : outcomes)
        std::printf("[ .... ] 结局 %-24s %s\n", entry.first.c_str(),
            OutcomeName(entry.second));
    if (g_failures == 0) {
        std::printf("[  PASS] crash matrix: all checks passed\n");
        return 0;
    }
    std::printf("[  FAIL] crash matrix: %d check(s) failed\n", g_failures);
    return 1;
}