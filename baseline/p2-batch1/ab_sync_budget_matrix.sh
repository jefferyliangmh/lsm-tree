#!/usr/bin/env bash
# ============================================================================
# sync_wal=true 预算模式调优矩阵（统一口径交错）
# 背景: 严格模式（interval=0）~1000 ops/s 被 fsync 钉死；options.h 注释
#   建议"落盘约 1ms 的盘上 interval=10000"。本机 fsync p50≈2.3ms，
#   需实测本机最优 interval。预算模式语义：进程崩溃不丢已返回写，
#   掉电最多丢未刷完段（注释明示）；显式 WriteOptions.sync=true 仍
#   返回前 fsync（B.2 契约，case7/8 守护）。
# 所有组共享同一 run 函数（8线程×2万×100B=16万写，sync=1，diagnostics=1，
# memtable 库默认 16MiB），只改被测环境变量；3 轮交错。
# 组:
#   strict     interval=0（严格，对照）
#   int1000    interval=1000µs（1ms）
#   int5000    interval=5000µs
#   int10000   interval=10000µs（注释建议值）
#   int20000   interval=20000µs
#   bytes256k  interval=0 + bytes_per_sync=256KiB（按字节触发）
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_sb_run.bat"

run() {  # $1=组名 $2=轮次
    local grp=$1 r=$2
    printf '@echo off\r\nbuild-msvc\\lsm_bench_mt.exe 8 10000 20000 1 C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_sb_%s_r%s 1 > baseline\\p2-batch1\\sb_%s_r%s.txt 2>&1\r\n' \
        "$grp" "$r" "$grp" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_sb_run.bat"
}

for r in 1 2 3; do
    run strict "$r"
    LSM_WAL_SYNC_INTERVAL_US=1000 run int1000 "$r"
    LSM_WAL_SYNC_INTERVAL_US=5000 run int5000 "$r"
    LSM_WAL_SYNC_INTERVAL_US=10000 run int10000 "$r"
    LSM_WAL_SYNC_INTERVAL_US=20000 run int20000 "$r"
    LSM_WAL_BYTES_PER_SYNC=262144 run bytes256k "$r"
done

echo "== sync-budget matrix (3 interleaved rounds, 160k writes) =="
for g in strict int1000 int5000 int10000 int20000 bytes256k; do
    echo "-- $g"
    grep -hE "Writes:" "$OUT/sb_${g}_r"*.txt
    grep -hE "MT-WRITE-LAT" "$OUT/sb_${g}_r"*.txt | sed 's/.*p50/p50/'
done