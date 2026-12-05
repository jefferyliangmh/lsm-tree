#!/usr/bin/env bash
# 统一口径 A/B：所有组共享同一份基线 opt（仅被测变量不同）。
# 基线：memtable 4MiB/1000000 条、L0 触发 4、写缓冲 64KiB、
#       spin/direct/lockfree/async 全开、flush 串行（隔离并行 flush 变量）。
# 被测变量：compaction_threads × max_parallel_compactions。
set -u
BIN=./build-msvc/lsm_bench_mt.exe
OUT=baseline/p2-batch1
ROOT='C:\Users\Home\AppData\Local\Temp\lsm_ab'

# 统一基线（每组完全一致）
base_env() {
  export LSM_MEMTABLE_BYTES=4194304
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

run() {  # $1=tag $2=compact_threads $3=parallel $4=round
  base_env
  export LSM_COMPACT_THREADS=$2
  export LSM_COMPACT_PARALLEL=$3
  MSYS2_ARG_CONV_EXCL='*' "$BIN" 8 100000 200000 0 "$ROOT\\$1" 1 \
    > "$OUT/ab_${1}_r$4.txt" 2>&1
}

for r in 1 2 3; do
  run t1p1 1 1 "$r"   # 基线：单线程池单任务
  run t4p1 4 1 "$r"   # 4 线程池但单任务（隔离线程池开销）
  run t4p4 4 4 "$r"   # 4 路并行（被测）
done

echo "== t1p1 基线 =="; grep -hE "Writes:" "$OUT"/ab_t1p1_r*.txt
echo "== t4p1 四线程池单任务 =="; grep -hE "Writes:" "$OUT"/ab_t4p1_r*.txt
echo "== t4p4 四路并行 =="; grep -hE "Writes:" "$OUT"/ab_t4p4_r*.txt