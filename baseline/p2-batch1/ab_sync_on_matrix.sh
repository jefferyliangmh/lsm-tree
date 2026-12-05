#!/usr/bin/env bash
# ============================================================================
# sync_wal=true 默认值调优矩阵（统一口径交错，短口径）
# 背景: 严格落盘被 fsync p50≈2.3ms 物理钉死；聚批窗口 200µs 是分支笔记
#   明确"留待实测"的未决项；预分配 1MiB 粒度未单独 A/B。
# 所有组共享同一 run 函数（8线程×2万×100B=16万写，sync=1，diagnostics=1，
# memtable 库默认 16MiB），只改被测环境变量；3 轮交错。
# ★ 短口径原因：严格 fsync ~780 ops/s，20万/线程需 40 分钟/轮；
#   16 万写总量 ~200s/轮足以区分聚批/预分配效果（同口径互比）。
# 组:
#   base       库默认（group=200µs, prealloc=1MiB）
#   group0     聚批关（0）
#   group50    聚批窗口 50µs
#   group1000  聚批窗口 1000µs
#   prealloc0  预分配关
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_so_run.bat"

run() {  # $1=组名 $2=轮次
    local grp=$1 r=$2
    printf '@echo off\r\nbuild-msvc\\lsm_bench_mt.exe 8 10000 20000 1 C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_so2_%s_r%s 1 > baseline\\p2-batch1\\so2_%s_r%s.txt 2>&1\r\n' \
        "$grp" "$r" "$grp" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_so_run.bat"
}

for r in 1 2 3; do
    run base "$r"
    LSM_WAL_GROUP_US=0 run group0 "$r"
    LSM_WAL_GROUP_US=50 run group50 "$r"
    LSM_WAL_GROUP_US=1000 run group1000 "$r"
    LSM_WAL_PREALLOC=0 run prealloc0 "$r"
done

echo "== sync=on matrix (3 interleaved rounds, 160k writes) =="
for g in base group0 group50 group1000 prealloc0; do
    echo "-- $g"
    grep -hE "Writes:" "$OUT/so2_${g}_r"*.txt
    grep -hE "MT-WRITE-LAT" "$OUT/so2_${g}_r"*.txt | sed 's/.*p50/p50/'
done