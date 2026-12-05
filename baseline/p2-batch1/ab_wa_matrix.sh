#!/usr/bin/env bash
# ============================================================================
# 写放大治理 + DownForce 决策实测（统一口径）
# 所有组共享同一 run 函数（lsm_bench_io_account 8线程×20万×100B，sync=off，
# 与 bench_mt 同一组覆盖参数），只改被测环境变量；交错执行排除机器漂移。
# 组:
#   base        库默认（leveled，单任务）
#   par4        并行归并4（冲突率观测：candidates/blocked）
#   tiered      size-tiered（降 WA 候选）
#   hybrid      hybrid（降 WA 候选）
#   bigmem      memtable 16MiB（减少 flush/L0 产出）
#   smallbase   L1 容量 16MiB（浅层快消化，WA 分布对照）
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_wa_run.bat"

run() {  # $1=组名 $2=轮次
    local grp=$1 r=$2
    printf '@echo off\r\nbuild-msvc\\lsm_bench_io_account.exe 8 200000 100 > baseline\\p2-batch1\\wa_%s_r%s.txt 2>&1\r\n' \
        "$grp" "$r" "$grp" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_wa_run.bat"
}

for r in 1 2 3; do
    run base "$r"
    LSM_COMPACT_PARALLEL=4 LSM_COMPACT_THREADS=4 run par4 "$r"
    LSM_POLICY=1 run tiered "$r"
    LSM_POLICY=2 run hybrid "$r"
    LSM_MEMTABLE_BYTES=16777216 LSM_MEMTABLE_ENTRIES=140000 run bigmem "$r"
    LSM_LEVEL_BASE=16777216 run smallbase "$r"
done

echo "== WA matrix summary =="
for g in base par4 tiered hybrid bigmem smallbase; do
    echo "-- $g"
    grep -hE "write-phase|conflict|wa-by-level" "$OUT/wa_${g}_r"*.txt
done