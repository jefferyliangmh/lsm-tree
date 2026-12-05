#!/usr/bin/env bash
# ============================================================================
# 慢态根因：库基准快/慢轮交错采样（diagnostics=1，统一口径）
# 目的: 慢轮与快轮的写延迟分布/背压计数对照——若慢轮 p99/max 与 stops
#   同步恶化而设备裸写探测无衰减，则慢态来自库内背压链条而非设备。
# 8 轮同参数交错（无被测变量，纯采样机器双态）。
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_si_run.bat"

for r in 1 2 3 4 5 6 7 8; do
    printf '@echo off\r\nbuild-msvc\\lsm_bench_mt.exe 8 100000 200000 0 C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_si_r%s 1 > baseline\\p2-batch1\\si_r%s.txt 2>&1\r\n' \
        "$r" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_si_run.bat"
done

echo "== slow-state interleave (8 rounds) =="
for r in 1 2 3 4 5 6 7 8; do
    echo "-- r$r"
    grep -hE "Writes:|MT-WRITE-LAT|slowdowns|stops|capacity" "$OUT/si_r$r.txt" | head -5
done