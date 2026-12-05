@echo off
build-msvc\lsm_soak.exe --seconds 60 --keys 1000000 --threads 4 --read-pct 20 --vmin 64 --vmax 256 --sample-secs 10 --report baseline\p2-batch1\diag_levels.txt > baseline\p2-batch1\diag_levels_log.txt 2>&1
