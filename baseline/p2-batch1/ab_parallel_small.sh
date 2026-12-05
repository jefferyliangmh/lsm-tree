#!/usr/bin/env bash
# 统一口径 A/B（小 memtable L0 压力场景）：仅 compaction_threads×parallel 不同。
set -u
BIN=./build-msvc/lsm_bench_mt.exe
OUT=baseline/p2-batch1
ROOT='C:\Users\Home\AppData\Local\Temp\lsm_abs'

base_env() {
  export LSM_MEMTABLE_BYTES=1048576      # 1MiB：flush 频繁，L0 压力大
  export LSM_MEMTABLE_ENTRIES=1000000
  export LSM_LEVEL0_TRIGGER=4
  export LSM_WRITE_BUF=65536
  export LSM_WAL_SPIN_NS=12000
  export LSM_WAL_DIRECT=1
  export LSM_LOCKFREE_BP=1
  export LSM_ASYNC_ROTATE=1
  export LSM_PAR_FLUSH=1
  export LSM_IMM_STOP=4
  export LSM_IMM_SLOWDOWN=2
  export LSM_MAX_BACKLOG=2
}
run() {
  base_env
  export LSM_COMPACT_THREADS=$2
  export LSM_COMPACT_PARALLEL=$3
  MSYS2_ARG_CONV_EXCL='*' "$BIN" 8 100000 200000 0 "$ROOT\\$1" 1 \
    > "$OUT/abs_${1}_r$4.txt" 2>&1
}
for r in 1 2 3; do
  run t1p1 1 1 "$r"
  run t4p4 4 4 "$r"
done
echo "== small t1p1 =="; grep -hE "Writes:" "$OUT"/abs_t1p1_r*.txt
echo "== small t4p4 =="; grep -hE "Writes:" "$OUT"/abs_t4p4_r*.txt
echo "== small t1p1 levels =="; grep -hE "Stats:" "$OUT"/abs_t1p1_r*.txt
echo "== small t4p4 levels =="; grep -hE "Stats:" "$OUT"/abs_t4p4_r*.txt