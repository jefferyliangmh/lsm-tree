#!/usr/bin/env bash
# ============================================================================
# 文件: scripts/linux_baseline.sh
# 用途: A.3 Linux 侧性能基线补测（在 Linux/WSL 环境运行；本机 WSL 受阻，
#       脚本为交付件，待环境就绪后执行）。
# 内容: ① io_uring 可用性探测记录；② bench / bench_mt / bench_write_contention
#       各五轮取中位；③ 汇总归档 baseline/p2-linux/基线报告.md。
# 用法: bash scripts/linux_baseline.sh [轮数，默认 5]
# 门槛: 与 Windows 门槛同构（MT-WRITE/MT-MIXED/MT-READ 吞吐、写 p95/p99），
#       Linux 数值以本脚本实测为准，不沿用 Windows 数值。
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT="$(pwd)"
ROUNDS="${1:-5}"
BUILD="$ROOT/build-linux"
OUT="$ROOT/baseline/p2-linux"
mkdir -p "$OUT"

echo "== 步骤 1: 构建（Release）=="
cmake -S "$ROOT" -B "$BUILD" -DCMAKE_BUILD_TYPE=Release
cmake --build "$BUILD" --parallel

echo "== 步骤 2: io_uring 可用性探测 =="
{
    echo "- 内核: $(uname -r)"
    if [ -e /usr/include/liburing.h ] || ldconfig -p 2>/dev/null | grep -q liburing; then
        echo "- liburing: 存在（CMake HAS_LIBURING 探测结果见构建日志）"
    else
        echo "- liburing: 缺失（引擎回退同步写路径）"
    fi
    # 只取变量赋值行（如 URING_LIB:FILEPATH=...），排除 // 开头的缓存注释行
    #（首轮云端实跑发现裸 grep -i 会把 CMAKE_*_FLAGS 的注释一起带进来）。
    grep -i "uring" "$BUILD/CMakeCache.txt" 2>/dev/null | grep -v "^//" || true
    echo "- 运行口径提示: 编译期有 liburing 不代表 io_uring 可用；若基准输出出现"
    echo "  'queue_init failed: Operation not permitted' 即内核禁用 io_uring，"
    echo "  实际走线程池 pread 回退口径（功能等价，报告须如实标注）。"
} > "$OUT/io_uring探测.txt"
cat "$OUT/io_uring探测.txt"

echo "== 步骤 3: 三基准各 $ROUNDS 轮 =="
for bench in lsm_bench lsm_bench_mt lsm_bench_write_contention; do
    for i in $(seq 1 "$ROUNDS"); do
        echo "-- $bench round $i --"
        "$BUILD/$bench" > "$OUT/${bench}_r$i.txt" 2>&1
    done
done

echo "== 步骤 4: 汇总报告 =="
{
    echo "# Linux 基线报告（p2-linux）"
    echo
    echo "- 日期: $(date +%F)  主机: $(uname -srm)"
    echo "- 轮数: $ROUNDS（取中位；原始输出见同目录 *_r*.txt）"
    echo
    echo "## io_uring 探测"
    cat "$OUT/io_uring探测.txt"
    echo
    echo "## 各轮原始输出索引"
    ls "$OUT"/*_r*.txt
    echo
    echo "## 中位数提取说明"
    echo "从各轮输出提取 MT-WRITE/MT-MIXED/MT-READ 吞吐与写 p95/p99，"
    echo "排序取中位后填入验收门槛表（与 Windows 门槛同构，数值独立）。"
} > "$OUT/基线报告.md"

echo "完成: $OUT/基线报告.md"