#!/usr/bin/env bash
# ============================================================================
# E.3 Windows 性能验收：P1 门槛五轮（统一口径）
# 门槛（docs/生产化重构计划-下一阶段.md E.3）：
#   MT-WRITE ≥ 81567 ops/s；MT-MIXED ≥ 157309；MT-READ ≥ 2750422
#   写 p95 ≤ 148µs / p99 ≤ 230µs（中位判定）
# 口径：lsm_bench_mt 8 100000 200000 0（sync=off，diagnostics=0），
#   memtable 库默认 16MiB（遗留 4MiB 覆盖已清理）。五轮取中位。
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_e3_run.bat"

for r in 1 2 3 4 5; do
    printf '@echo off\r\nbuild-msvc\\lsm_bench_mt.exe 8 100000 200000 0 C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_e3_r%s 0 > baseline\\p2-batch1\\e3_r%s.txt 2>&1\r\n' \
        "$r" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_e3_run.bat"
done

echo "== E.3 perf gate (5 rounds) =="
for r in 1 2 3 4 5; do
    echo "-- r$r"
    grep -hE "MT-WRITE\]|MT-MIXED\]|MT-READ\]|MT-WRITE-LAT" "$OUT/e3_r$r.txt"
done