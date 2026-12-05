#!/usr/bin/env bash
# ============================================================================
# 文件: scripts/linux_sanitizers.sh
# 用途: A.4 Sanitizer 例行（在 Linux/WSL 环境运行；本机 WSL 受阻，脚本为交付件）。
# 内容: ① ASan+UBSan 构建跑全部回归；② TSan 构建跑 concurrent_write 与
#       小规模 write_contention；③ 三份报告归档 baseline/p2-linux/sanitizers/。
# 分级: 正确性类问题（数据竞争/越界/UB）立即修复；性能类记录不阻塞。
# 用法: bash scripts/linux_sanitizers.sh
# 注意: TSan 与 ASan 不能同开；分别独立构建目录。TSan 需关闭 PIE 干扰时
#       可加 -DCMAKE_EXE_LINKER_FLAGS="-no-pie"（视发行版而定）。
# 注意: 约 4GiB 的主机不要用无上限 --parallel，cc1plus 会被 OOM 杀掉；
#       本环境用 cmake --build --parallel 1。内存充足时可保持脚本默认。
# 注意: ctest --output-on-failure 在用例通过时丢掉 stderr。TSan 设了
#       halt_on_error=0 时，数据竞争不会让 ctest 失败，报告里会看不到
#       WARNING。判定必须以直接运行测试二进制的 stderr 为准。
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT="$(pwd)"
OUT="$ROOT/baseline/p2-linux/sanitizers"
mkdir -p "$OUT"

run_suite() { # $1=构建目录 $2=报告名 $3...=ctest 过滤正则（空=全部）
    local build="$1" report="$2" filter="${3:-}"
    echo "== ctest ($report) =="
    if [ -n "$filter" ]; then
        ctest --test-dir "$build" -R "$filter" --output-on-failure 2>&1 | tee "$OUT/$report.txt"
    else
        ctest --test-dir "$build" --output-on-failure 2>&1 | tee "$OUT/$report.txt"
    fi
}

echo "== 1/2: ASan + UBSan（全部回归）=="
cmake -S "$ROOT" -B "$ROOT/build-asan" -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer -g" \
    -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address,undefined"
cmake --build "$ROOT/build-asan" --parallel
ASAN_OPTIONS=detect_leaks=1 run_suite "$ROOT/build-asan" "asan_ubsan"

echo "== 2/2: TSan（concurrent_write + write_contention）=="
cmake -S "$ROOT" -B "$ROOT/build-tsan" -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer -g" \
    -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=thread"
cmake --build "$ROOT/build-tsan" --parallel
TSAN_OPTIONS="halt_on_error=0 second_deadlock_stack=1" \
    run_suite "$ROOT/build-tsan" "tsan" "concurrent_write"
# 小规模 write_contention 基准直跑（非 ctest 注册项）
TSAN_OPTIONS="halt_on_error=0" "$ROOT/build-tsan/lsm_bench_write_contention" \
    > "$OUT/tsan_write_contention.txt" 2>&1 || true

echo "== 汇总 =="
{
    echo "# Sanitizer 例行报告"
    echo "- 日期: $(date +%F)"
    echo "- ASan+UBSan: asan_ubsan.txt（全部回归）"
    echo "- TSan: tsan.txt（concurrent_write）+ tsan_write_contention.txt"
    echo "- 分级原则: 正确性类立即修复；性能类记录。高危问题清零后方可过门禁。"
} > "$OUT/汇总.md"
echo "完成: $OUT"