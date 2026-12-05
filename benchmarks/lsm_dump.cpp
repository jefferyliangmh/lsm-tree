// ============================================================================
// 文件: benchmarks/lsm_dump.cpp
// 模块: D.2 属性导出的兼容入口
// 职责: 把旧命令行翻译成 `lsm_ops dump`，输出格式与 lsm_ops 相同。
//
// 命令行（保持原用法）:
//   lsm_dump <db-path> [property|--all]
//   lsm_dump --create-demo <db-path> [property|--all]
// 新用法同样可用: lsm_ops dump --db PATH [--property NAME] [--json]
// 退出码与 lsm_ops 一致：0 成功，1 属性错误，2 参数缺失，3 打不开库。
// ============================================================================
#include <cstdio>
#include <string>
#include <vector>

int RunOps(int argc, char** argv);

int main(int argc, char** argv) {
    std::vector<std::string> owned;
    owned.emplace_back(argv[0] ? argv[0] : "lsm_dump");
    owned.emplace_back("dump");
    if (argc < 2) {
        std::fprintf(stderr,
            "usage: lsm_dump <db-path> [property|--all]\n"
            "       lsm_dump --create-demo <db-path> [property|--all]\n");
        return 2;
    }
    int i = 1;
    if (std::string(argv[1]) == "--create-demo") {
        if (argc < 3) {
            std::fprintf(stderr, "lsm-ops: missing database path\n");
            return 2;
        }
        owned.emplace_back("--create-demo");
        owned.emplace_back("--db");
        owned.emplace_back(argv[2]);
        i = 3;
    } else {
        owned.emplace_back("--db");
        owned.emplace_back(argv[1]);
        i = 2;
    }
    if (i < argc && std::string(argv[i]) != "--all") {
        owned.emplace_back("--property");
        owned.emplace_back(argv[i]);
    }
    std::vector<char*> ptrs;
    ptrs.reserve(owned.size() + 1);
    for (auto& s : owned) ptrs.push_back(s.data());
    ptrs.push_back(nullptr);
    return RunOps(static_cast<int>(owned.size()), ptrs.data());
}
