@echo off
build-msvc\lsm_soak.exe --seconds 120 --keys 1000000 --threads 4 --read-pct 20 --vmin 64 --vmax 256 --sample-secs 10 --report baseline\p2-batch1\diag_1m_120s.txt > baseline\p2-batch1\diag_1m_log.txt 2>&1
