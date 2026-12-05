@echo off
REM E.2 长稳验收串行链（写密集 1h → 混合 1h → 10GB 级 1h）
REM 三档顺序执行，避免并发污染口径；报告各自归档。
build-msvc\lsm_soak.exe --seconds 3600 --keys 1000000 --threads 4 --read-pct 0 --vmin 64 --vmax 256 --report baseline\p2-batch1\e2_soak_write_1h.txt > baseline\p2-batch1\e2_soak_write_1h_log.txt 2>&1
build-msvc\lsm_soak.exe --seconds 3600 --keys 1000000 --threads 4 --read-pct 20 --vmin 64 --vmax 256 --report baseline\p2-batch1\e2_soak_mixed_1h.txt > baseline\p2-batch1\e2_soak_mixed_1h_log.txt 2>&1
build-msvc\lsm_soak.exe --seconds 3600 --keys 10000000 --threads 4 --read-pct 20 --vmin 1024 --vmax 1024 --report baseline\p2-batch1\e2_soak_10gb.txt > baseline\p2-batch1\e2_soak_10gb_log.txt 2>&1
echo CHAIN_DONE > baseline\p2-batch1\e2_chain_done.txt