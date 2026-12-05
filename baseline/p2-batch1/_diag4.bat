@echo off
set LSM_SOAK_COMPACT_THREADS=4
set LSM_SOAK_FLUSH_THREADS=2
build-msvc\lsm_soak.exe --seconds 120 --keys 1000000 --threads 4 --read-pct 20 --vmin 64 --vmax 256 --sample-secs 10 --report baseline\p2-batch1\diag_1m_t4.txt > baseline\p2-batch1\diag_1m_t4_log.txt 2>&1
