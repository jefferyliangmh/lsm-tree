// ============================================================================
// 文件: benchmarks/lsm_dump.cpp
// 模块: D.2 属性导出小工具（lsm_dump）
// 职责: 以只读方式打开既有库，把 GetProperty 文本化观测数据打印到 stdout，
//       对接监控系统文本采集。不写任何文件、不改库状态。
//
// 命令行:
//   lsm_dump <db-path> [property|--all]
//   property ∈ {lsm.stats, lsm.level-files, lsm.level-bytes, lsm.write-path,
//               lsm.compaction, lsm.pending}；缺省或 --all 打印全部。
// 退出码: 0=成功；1=打开失败/未知属性；2=参数缺失。
// 注意: 只读打开（OpenReadOnly），可与读写实例并存；平台分支仅限临时目录无。
// ============================================================================
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "lsm/db.h"
#include "lsm/options.h"

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr,
            "usage: lsm_dump <db-path> [property|--all]\n"
            "       lsm_dump --create-demo <db-path>   (write a demo DB then dump)\n");
        return 2;
    }
    // --create-demo: 建一个演示库（写+flush+compact）再以只读导出，供冒烟自验。
    bool demo = false;
    std::string db_path;
    std::string prop = "--all";
    if (std::strcmp(argv[1], "--create-demo") == 0) {
        if (argc < 3) { std::fprintf(stderr, "missing db-path\n"); return 2; }
        demo = true;
        db_path = argv[2];
        if (argc > 3) prop = argv[3];
    } else {
        db_path = argv[1];
        if (argc > 2) prop = argv[2];
    }

    if (demo) {
        lsm::Options wopt;
        wopt.db_path = db_path;
        try {
            lsm::DB wdb(wopt);
            for (int i = 0; i < 5000; ++i)
                wdb.Put("demo_" + std::to_string(i), "value_" + std::to_string(i));
            wdb.Flush();
            wdb.Compact();
        } catch (const std::exception& e) {
            std::fprintf(stderr, "create demo failed: %s\n", e.what());
            return 1;
        }
    }

    lsm::Options opt;
    opt.db_path = db_path;
    std::unique_ptr<lsm::DB> db;
    try {
        db = lsm::DB::OpenReadOnly(opt);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "open failed: %s\n", e.what());
        return 1;
    }

    const std::vector<std::string> all = {
        "lsm.stats", "lsm.level-files", "lsm.level-bytes",
        "lsm.write-path", "lsm.compaction", "lsm.pending" };
    std::vector<std::string> targets;
    if (prop == "--all") targets = all;
    else targets.push_back(prop);

    int rc = 0;
    for (const auto& name : targets) {
        std::string value;
        auto st = db->GetProperty(name, &value);
        if (!st.ok()) {
            std::fprintf(stderr, "[%s] %s\n", name.c_str(), st.ToString().c_str());
            rc = 1;
            continue;
        }
        std::printf("=== %s ===\n%s", name.c_str(), value.c_str());
    }
    return rc;
}