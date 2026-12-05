@echo off
set LSM_PAR_FLUSH=2
build-msvc\lsm_soak.exe --seconds 120 --keys 100000 --threads 4 --read-pct 20 --vmin 64 --vmax 256 --report baseline\p2-batch1\soak_batched.txt > baseline\p2-batch1\soak_batched_log.txt 2>&1
