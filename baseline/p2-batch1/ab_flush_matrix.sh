#!/usr/bin/env bash
# ============================================================================
# 统一口径交错 A/B：flush 并行构建 × 写缓冲 × 默认组
# 所有组共享同一 run 函数（同线程/键数/操作数/sync=off/diagnostics=0/同根目录
# 规则），只改被测环境变量；交错执行排除机器状态漂移。
# 组: default(库默认) / parflush2(并行构建2) / wb1m(1MiB写缓冲) / both(两者)
# 注: 经临时 .bat 包装启动（MSYS 直接启动本会话新链 exe 偶发 127；
#     bash 函数内嵌套 cmd //c 引号会被 MSYS 破坏，bat 文件路径最稳）。
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_fm_run.bat"

run() {  # $1=组名 $2=轮次; 环境变量由调用方前缀注入（bat 继承）
    local grp=$1 r=$2
    printf '@echo off\r\nbuild-msvc\\lsm_bench_mt.exe 8 100000 200000 0 C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_fm_%s_r%s 0 > baseline\\p2-batch1\\fm_%s_r%s.txt 2>&1\r\n' \
        "$grp" "$r" "$grp" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_fm_run.bat"
}

for r in 1 2 3 4 5; do
    run default "$r"
    LSM_PAR_FLUSH=2 run parflush2 "$r"
    LSM_WRITE_BUF=1048576 run wb1m "$r"
    LSM_PAR_FLUSH=2 LSM_WRITE_BUF=1048576 run both "$r"
done

echo "== flush matrix (5 interleaved rounds) =="
for g in default parflush2 wb1m both; do
    echo "-- $g"
    grep -hE "Writes:" "$OUT/fm_${g}_r"*.txt
done