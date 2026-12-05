#!/usr/bin/env bash
# ============================================================================
# 批收尾重构后同口径复测：default vs parflush2（批收尾生效路径）
# 与 ab_flush_matrix.sh 完全同一参数/根目录规则/交错方式，只改被测变量。
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_bm_run.bat"

run() {  # $1=组名 $2=轮次
    local grp=$1 r=$2
    printf '@echo off\r\nbuild-msvc\\lsm_bench_mt.exe 8 100000 200000 0 C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_bm_%s_r%s 0 > baseline\\p2-batch1\\bm_%s_r%s.txt 2>&1\r\n' \
        "$grp" "$r" "$grp" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_bm_run.bat"
}

for r in 1 2 3 4 5; do
    run default "$r"
    LSM_PAR_FLUSH=2 run parflush2 "$r"
done

echo "== batched-finish matrix (5 interleaved rounds) =="
for g in default parflush2; do
    echo "-- $g"
    grep -hE "Writes:" "$OUT/bm_${g}_r"*.txt
done