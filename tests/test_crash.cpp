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
//   current_before / current_after : CURRENT 原子切换前 / 后被杀\n//   wal_budget_confirmed           : CAS 预算模式 Put 返回后立即进程退出，确认写必须保留
//
// 用法: lsm_crash_test <worker_exe 路径> [case 号 1..11]
//   CTest 注册为 add_test(NAME crash COMMAND lsm_crash_test
//   $<TARGET_FILE:lsm_crash_worker>)；不传 case 号则十一模式全跑。
// 注意事项: 每模式独立目录 temp/lsm_crash_tests/<mode>；驱动先建空库。
//   tracked WAL bootstrap 后 MANIFEST 初始计数为 3（快照、文件号预留、
//   generation 创建）；worker 以 reservation=1 确定性追加，current_* 阈值为27。
//   子进程退出码必须为 3（按计划被杀）；0=注入未命中，判失败。
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <set>
#include <string>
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
    void RunCase(const fs::path& worker_exe, const std::string& mode) {
        Step(("崩溃模式: " + mode).c_str());
        const fs::path dir = Root() / mode;
        const fs::path side = Root() / (mode + "_side.txt");
        fs::remove_all(dir);
        fs::remove(side);

        // ① 预建空库（MANIFEST=1 条快照；LOCK 随析构释放，worker 可正常取锁）。
        BootstrapEmptyDb(dir);

        // ② 拉起崩溃子进程；退出码必须为 3（在装填的注入点被杀）。
        const int code = RunWorker(worker_exe, dir, mode, side);
        char buf[160];
        std::snprintf(buf, sizeof(buf), "%s 子进程按计划在注入点被杀(exit=3)",
            mode.c_str());
        Check(code == 3, buf);
        if (code != 3) return;   // 未命中/异常退出：现场不可信，跳过后续校验

        // ③ 读取确认清单。wal_* 模式首键写到一半即被杀，确认清单为空属预期
        //    （校验口径=库可开、无撕裂、可续写）；其余模式至少 3 键。
        const std::set<int> confirmed = ReadConfirmed(side);
        const bool wal_mode = (mode == "wal_partial" || mode == "wal_after");
        if (wal_mode) {
            std::snprintf(buf, sizeof(buf), "%s 确认清单为空(首键未确认即被杀)",
                mode.c_str());
            Check(confirmed.empty(), buf);
        } else {
            std::snprintf(buf, sizeof(buf), "%s 确认清单非空(%zu 键)",
                mode.c_str(), confirmed.size());
            Check(!confirmed.empty(), buf);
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

        const bool manifest_partial = (mode == "manifest_partial");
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
        if (!opened) return;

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
    }

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr,
            "usage: lsm_crash_test <worker_exe> [case 1..11]\n");
        return 1;
    }
    const fs::path worker_exe = fs::path(argv[1]);
    if (!fs::exists(worker_exe)) {
        std::fprintf(stderr, "[crash-test] worker exe not found: %s\n",
            worker_exe.generic_string().c_str());
        return 1;
    }

    // 十一模式固定顺序（与 crash_worker.cpp 的 mode 字符串一一对应）。
    const std::vector<std::string> modes = {
        "wal_partial", "wal_after", "wal_budget_confirmed",
        "sst_partial", "sst_after",
        "manifest_partial", "manifest_after",
        "current_before", "current_after",
        "seq_compact", "seq_rotate",
    };

    if (argc >= 3) {
        const int idx = std::atoi(argv[2]);
        if (idx < 1 || idx > static_cast<int>(modes.size())) {
            std::fprintf(stderr, "[crash-test] case out of range: %d\n", idx);
            return 1;
        }
        RunCase(worker_exe, modes[static_cast<size_t>(idx - 1)]);
    } else {
        for (const auto& mode : modes) RunCase(worker_exe, mode);
    }

    if (g_failures == 0) {
        std::printf("[  PASS] crash matrix: all checks passed\n");
        return 0;
    }
    std::printf("[  FAIL] crash matrix: %d check(s) failed\n", g_failures);
    return 1;
}