#!/usr/bin/env bash
# ============================================================================
# 库默认口径验证：bigmem 收益是否就是"回归库默认"
# 背景: bench_mt 覆盖 memtable=4MiB/35000 条（早期调优遗留），而库默认
#   已是 16MiB/100000 条。sr_bigmem（16MiB）中位 453k vs base 319k。
# 组:
#   benchovr   基准覆盖口径（4MiB/35000，即 sr_base）
#   libdflt    库默认口径（16MiB/100000，LSM_MEMTABLE_* 显式设回默认值）
#   libdflt8   库默认 + stop8（慢态吸收）
# 5 轮交错。
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_ld_run.bat"

run() {
    local grp=$1 r=$2
    printf '@echo off\r\nbuild-msvc\\lsm_bench_mt.exe 8 100000 200000 0 C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_ld_%s_r%s 1 > baseline\\p2-batch1\\ld_%s_r%s.txt 2>&1\r\n' \
        "$grp" "$r" "$grp" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_ld_run.bat"
}

for r in 1 2 3 4 5; do
    run benchovr "$r"
    LSM_MEMTABLE_BYTES=16777216 LSM_MEMTABLE_ENTRIES=100000 run libdflt "$r"
    LSM_MEMTABLE_BYTES=16777216 LSM_MEMTABLE_ENTRIES=100000 LSM_IMM_STOP=8 run libdflt8 "$r"
done

echo "== library-default matrix =="
for g in benchovr libdflt libdflt8; do
    echo "-- $g"
    grep -hE "Writes:" "$OUT/ld_${g}_r"*.txt
done