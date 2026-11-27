#!/usr/bin/env bash
# P1 最终验收测量：默认组 vs LSM_P1=1 + LSM_WIN_LOCKFREE_READ=1 组，
# 各 5 轮，口径与 P0 基线一致（sync_wal=false）。输出到 p1-final，不覆盖旧轮次。
set -u
ROOT="C:/Users/Home/Desktop/lsm-tree"
BIN="$ROOT/build-msvc/Release"
OUT="$ROOT/baseline/p1-final"
BROOT="$ROOT/build-msvc/benchroot"
mkdir -p "$OUT" "$BROOT"

for grp in default p1; do
  if [ "$grp" = "p1" ]; then
    export LSM_P1=1
    export LSM_WIN_LOCKFREE_READ=1
  else
    unset LSM_P1 || true
    unset LSM_WIN_LOCKFREE_READ || true
  fi
  for r in 1 2 3 4 5; do
    echo "=== group=$grp round=$r wc begin ==="
    timeout 300 "$BIN/lsm_bench_write_contention.exe" > "$OUT/${grp}_wc_round_${r}.log" 2>&1
    echo "group=$grp round=$r wc exit=$?"
    timeout 600 "$BIN/lsm_bench_mt.exe" 8 500000 200000 0 "$BROOT" 1 > "$OUT/${grp}_mt_round_${r}.log" 2>&1
    echo "group=$grp round=$r mt exit=$?"
  done
done
echo "ALL_DONE"