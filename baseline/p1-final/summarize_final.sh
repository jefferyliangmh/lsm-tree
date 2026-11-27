#!/usr/bin/env bash
# 解析 A/B 日志，输出各指标 5 轮中位数与 min~max。
set -u
OUT="C:/Users/Home/Desktop/lsm-tree/baseline/p1-final"
TMP="$OUT/_kv"
mkdir -p "$TMP"
: > "$TMP/integrity.txt"

extract_mt() {
  awk '
    /P1 tuning:/ { print "tuning", $3 }
    /  Put: / { for(i=1;i<=NF;i++) if($i=="ops/s,") print "put_preload", $(i-1) }
    /  Writes: / { for(i=1;i<=NF;i++) if($i=="=>") print "mt_write_ops", $(i+1) }
    /\[MT-WRITE-LAT\]/ { for(i=1;i<=NF;i++){ if($i~/^p50=/){split($i,a,"=");print "mt_write_p50",a[2]} if($i~/^p95=/){split($i,a,"=");print "mt_write_p95",a[2]} if($i~/^p99=/){split($i,a,"=");print "mt_write_p99",a[2]} if($i~/^max=/){split($i,a,"=");print "mt_write_max",a[2]} } }
    /\[MT-READ\] / { for(i=1;i<=NF;i++) if($i=="=>") print "mt_read_ops", $(i+1) }
    /\[MT-READ-LAT\]/ { for(i=1;i<=NF;i++){ if($i~/^p95=/){split($i,a,"=");print "mt_read_p95",a[2]} if($i~/^p99=/){split($i,a,"=");print "mt_read_p99",a[2]} } }
    /\[MT-MIXED\] / { for(i=1;i<=NF;i++) if($i=="=>") print "mt_mixed_ops", $(i+1) }
    /\[MT-MIXED-LAT\]/ { for(i=1;i<=NF;i++){ if($i~/^p50=/){split($i,a,"=");print "mt_mixed_p50",a[2]} if($i~/^p95=/){split($i,a,"=");print "mt_mixed_p95",a[2]} if($i~/^p99=/){split($i,a,"=");print "mt_mixed_p99",a[2]} } }
    /\[WRITE-PATH\]/ { wp++; if(wp==1){ for(i=1;i<=NF;i++){ if($i~/^capacity=/){split($i,a,"=");sub(/\(.*/,"",a[2]);print "wp_capacity",a[2]} if($i~/^WAL=/){split($i,a,"=");sub(/\(.*/,"",a[2]);print "wp_wal",a[2]} if($i~/^rotation=/){split($i,a,"=");sub(/\(.*/,"",a[2]);print "wp_rotation",a[2]} if($i~/^write_lock=/){split($i,a,"=");sub(/\(.*/,"",a[2]);print "wp_write_lock",a[2]} } } }
    /\[WAL-DETAIL\]/ { wd++; if(wd==1){ for(i=1;i<=NF;i++){ if($i~/^mutex=/){split($i,a,"=");print "wal_mutex",a[2]} if($i~/^queue=/){split($i,a,"=");print "wal_queue",a[2]} if($i~/^append_io=/){split($i,a,"=");print "wal_append_io",a[2]} if($i~/^avg_batch=/){split($i,a,"=");print "avg_batch",a[2]} } } }
    /\[BG-FLUSH\]/ { bf++; if(bf==1){ for(i=1;i<=NF;i++){ if($i~/^count=/){split($i,a,"=");print "bg_flush_count",a[2]} if($i~/^avg=/){split($i,a,"=");print "bg_flush_avg_ms",a[2]} } } }
    /  Stats: / { for(i=1;i<=NF;i++){ if($i~/^slowdowns=/){split($i,a,"=");print "slowdowns",a[2]} if($i~/^stops=/){split($i,a,"=");print "stops",a[2]} } }
    /Post-MT verify: errors=/ { split($NF,a,"="); print "post_verify_errors", a[2] }
    /keys after restart/ { print "restart_keys", $2; for(i=1;i<=NF;i++) if($i=="in") { v=$(i+1); sub(/s$/,"",v); print "restart_secs", v } }
  ' "$1"
}

extract_wc() {
  awk '
    /^threads=/ { combo="s" substr($2,6) "_t" substr($1,9); for(i=1;i<=NF;i++){ if($i~/^ops\/s=/){split($i,a,"=");print "wc_" combo "_ops", a[2]} } }
    /avg_batch=/ { for(i=1;i<=NF;i++) if($i~/^avg_batch=/){split($i,a,"=");print "wc_" combo "_batch", a[2]} }
    /wal_queue_wait=/ { for(i=1;i<=NF;i++) if($i~/^wal_queue_wait=/){split($i,a,"=");v=a[2];sub(/%$/,"",v);print "wc_" combo "_queue_pct", v} }
  ' "$1"
}

for grp in default p1; do
  for r in 1 2 3 4 5; do
    extract_mt "$OUT/${grp}_mt_round_${r}.log" > "$TMP/${grp}_mt_${r}.kv"
    extract_wc "$OUT/${grp}_wc_round_${r}.log" > "$TMP/${grp}_wc_${r}.kv"
    bad=$(grep -Ei 'exception|corrupt|ABORT|IOError|failed' "$OUT/${grp}_mt_round_${r}.log" | wc -l)
    echo "integrity ${grp}_mt_${r}: bad_lines=${bad}" >> "$TMP/integrity.txt"
  done
done

# 汇总：对每个指标取 5 轮中位与 min~max
summarize() {
  local grp="$1" kind="$2"
  cat "$TMP/${grp}_${kind}_"*.kv | awk '{print $1}' | sort -u | while read -r m; do
    vals=$(grep -h "^$m " "$TMP/${grp}_${kind}_"*.kv | awk '{print $2}' | sort -n)
    n=$(echo "$vals" | wc -l)
    med=$(echo "$vals" | awk -v n="$n" 'NR==int((n+1)/2){print}')
    mn=$(echo "$vals" | head -1); mx=$(echo "$vals" | tail -1)
    printf "%s %s %s %s %s\n" "$m" "$med" "$mn" "$mx" "$n"
  done
}

{
  echo "== 指标 中位 min max 样本数 =="
  for grp in default p1; do
    echo "--- group=$grp mt ---"
    summarize "$grp" mt
    echo "--- group=$grp wc ---"
    summarize "$grp" wc
  done
  echo "--- integrity ---"
  sort "$TMP/integrity.txt" | uniq
} > "$OUT/汇总数据.txt"
cat "$OUT/汇总数据.txt"
echo "SUMMARIZE_DONE"