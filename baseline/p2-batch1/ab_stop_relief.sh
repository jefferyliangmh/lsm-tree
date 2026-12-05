#!/usr/bin/env bash
# ============================================================================
# 慢态缓解验证：stop 阈值放宽 × 大 memtable（统一口径交错）
# 根因数据: 慢轮 r1 stops=274/max=189ms vs 快轮 stops=40-120/max≤100ms；
#   设备裸写无衰减 → 慢态是瞬时 I/O 抖动经 stop=4 背压放大。
# 组:
#   base      库默认（stop=4, memtable 4MiB）
#   stop8     stop 阈值 8（抖动吸收缓冲加深）
#   stop16    stop 阈值 16
#   bigmem    memtable 16MiB（flush 频率降 4×）
#   combo     stop8 + memtable 16MiB
# ============================================================================
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
BAT="$OUT/_sr_run.bat"

run() {  # $1=组名 $2=轮次
    local grp=$1 r=$2
    printf '@echo off\r\nbuild-msvc\\lsm_bench_mt.exe 8 100000 200000 0 C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_sr_%s_r%s 1 > baseline\\p2-batch1\\sr_%s_r%s.txt 2>&1\r\n' \
        "$grp" "$r" "$grp" "$r" > "$BAT"
    cmd //d //c "baseline\\p2-batch1\\_sr_run.bat"
}

for r in 1 2 3 4 5; do
    run base "$r"
    LSM_IMM_STOP=8 run stop8 "$r"
    LSM_IMM_STOP=16 run stop16 "$r"
    LSM_MEMTABLE_BYTES=16777216 LSM_MEMTABLE_ENTRIES=140000 run bigmem "$r"
    LSM_IMM_STOP=8 LSM_MEMTABLE_BYTES=16777216 LSM_MEMTABLE_ENTRIES=140000 run combo "$r"
done

echo "== stop-relief matrix (5 interleaved rounds) =="
for g in base stop8 stop16 bigmem combo; do
    echo "-- $g"
    grep -hE "Writes:" "$OUT/sr_${g}_r"*.txt
    grep -hE "MT-WRITE-LAT" "$OUT/sr_${g}_r"*.txt | sed 's/.*p99/p99/'
done