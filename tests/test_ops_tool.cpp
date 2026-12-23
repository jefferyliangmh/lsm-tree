// ============================================================================
// 文件: tests/test_ops_tool.cpp
// 模块: lsm_ops / lsm_dump 冒烟
// 职责: 建一个小库，检查 status、磁盘阈值、检查点能重新打开、dump 与
//       旧命令行都能跑通。不改库的磁盘格式。
// 用法: lsm_ops_test <lsm_ops 可执行文件> <lsm_dump 可执行文件>
// ============================================================================
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "lsm/db.h"

#if !defined(_WIN32)
#include <sys/wait.h>
#endif

namespace fs = std::filesystem;

static int g_failed = 0;

#define CHECK(cond) do { \
    if (!(cond)) { \
        std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        ++g_failed; \
    } \
} while (0)

static std::string Quote(const std::string& s) {
    std::string o = "\"";
    for (char c : s) {
        if (c == '"') o += "\\\"";
        else o += c;
    }
    o += "\"";
    return o;
}

static int ExitOf(int rc) {
#if defined(_WIN32)
    return rc;
#else
    if (WIFEXITED(rc)) return WEXITSTATUS(rc);
    return rc;
#endif
}

struct Out {
    int code = -1;
    std::string text;
};

static Out Run(const std::string& bin, const std::vector<std::string>& args) {
    const fs::path out = fs::temp_directory_path() / "lsm_ops_test_out.txt";
    std::string cmd = Quote(bin);
    for (const auto& a : args) { cmd += " "; cmd += Quote(a); }
    cmd += " > ";
    cmd += Quote(out.string());
    cmd += " 2>&1";
#ifdef _WIN32
    // cmd.exe /c 的引号剥离规则：命令含多个引号且以引号开头时，cmd 会剥离
    // 首尾各一个引号，破坏带引号的 exe 路径（报 ERROR_INVALID_NAME=123）。
    // 整体再包一层引号，让 cmd 剥离外层、保留内层，与 POSIX shell 行为对齐。
    cmd = "\"" + cmd + "\"";
#endif
    Out r;
    r.code = ExitOf(std::system(cmd.c_str()));
    std::ifstream in(out);
    std::ostringstream ss;
    ss << in.rdbuf();
    r.text = ss.str();
    return r;
}

int main(int argc, char** argv) {
    if (argc < 3) {
        std::fprintf(stderr, "usage: lsm_ops_test <lsm_ops> <lsm_dump>\n");
        return 2;
    }
    const std::string ops = argv[1];
    const std::string dump = argv[2];
    const fs::path root = fs::temp_directory_path() / "lsm_ops_tool_test";
    std::error_code ec;
    fs::remove_all(root, ec);
    fs::create_directories(root, ec);
    const fs::path db_path = root / "db";
    const fs::path ckpt = root / "ckpt";

    {
        lsm::Options opt;
        opt.db_path = db_path.string();
        opt.level0_trigger = 1000;
        lsm::DB db(opt);
        CHECK(db.Put("k", "value-ops").ok());
        CHECK(db.Flush().ok());
    }

    auto st = Run(ops, { "status", "--db", db_path.string(), "--json", "--min-free-percent", "0" });
    CHECK(st.code == 0);
    CHECK(st.text.find("\"result\":\"ok\"") != std::string::npos);
    CHECK(st.text.find("\"command\":\"status\"") != std::string::npos);
    CHECK(st.text.find("\"stats_consistency\":\"weakly_consistent\"") != std::string::npos);

    auto bad = Run(ops, { "status", "--db", db_path.string(), "--immutable-max", "0",
        "--min-free-percent", "0" });
    CHECK(bad.code == 1);
    CHECK(bad.text.find("\"result\":\"alert\"") != std::string::npos ||
        bad.text.find("result") != std::string::npos);

    auto disk_ok = Run(ops, { "disk", "--path", db_path.string(), "--min-free-percent", "0" });
    CHECK(disk_ok.code == 0);
    CHECK(disk_ok.text.find("lsm-ops disk") != std::string::npos);

    auto disk_bad = Run(ops, { "disk", "--path", db_path.string(), "--json",
        "--min-free-percent", "101" });
    CHECK(disk_bad.code == 1);

    auto missing = Run(ops, { "status", "--db", (root / "no-such-db").string() });
    CHECK(missing.code == 3);

    auto usage = Run(ops, { "nope" });
    CHECK(usage.code == 2);

    auto bak = Run(ops, { "backup", "--db", db_path.string(), "--dest", ckpt.string(), "--json" });
    CHECK(bak.code == 0);
    CHECK(bak.text.find("\"verified\":\"yes\"") != std::string::npos);
    {
        lsm::Options opt;
        opt.db_path = ckpt.string();
        auto ro = lsm::DB::OpenReadOnly(opt);
        std::string v;
        CHECK(ro->Get("k", &v).ok());
        CHECK(v == "value-ops");
    }

    auto verified = Run(ops, { "verify", "--db", db_path.string(), "--json" });
    CHECK(verified.code == 0);
    CHECK(verified.text.find("\"command\":\"verify\"") != std::string::npos);
    CHECK(verified.text.find("\"proven\":\"requested-modes-only\"") != std::string::npos);
    CHECK(verified.text.find("\"external_reference_model_checked\":\"no\"") != std::string::npos);
    CHECK(verified.text.find("\"obsolete_wal_checked\":\"no\"") != std::string::npos);

    auto dumped = Run(dump, { db_path.string(), "lsm.stats" });
    CHECK(dumped.code == 0);
    CHECK(dumped.text.find("lsm-ops dump") != std::string::npos);
    CHECK(dumped.text.find("puts") != std::string::npos);

    auto watch = Run(ops, { "watch", "--db", db_path.string(), "--count", "1",
        "--interval", "1", "--min-free-percent", "0", "--json" });
    CHECK(watch.code == 0);
    CHECK(watch.text.find("\"command\":\"watch\"") != std::string::npos);

    fs::remove_all(root, ec);
    if (g_failed) {
        std::fprintf(stderr, "%d check(s) failed\n", g_failed);
        return 1;
    }
    std::printf("ops tool ok\n");
    return 0;
}
