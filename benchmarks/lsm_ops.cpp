// ============================================================================
// 文件: benchmarks/lsm_ops.cpp
// 模块: 运维工具入口（lsm_ops）
// 职责: 转给 RunOps。子命令和输出格式见 ops_tool.cpp / ops_report.h。
// ============================================================================
int RunOps(int argc, char** argv);

int main(int argc, char** argv) {
    return RunOps(argc, argv);
}
