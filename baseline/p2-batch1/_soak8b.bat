@echo off
set LSM_MEMTABLE_BYTES=16777216
set LSM_MEMTABLE_ENTRIES=100000
build-msvc\lsm_soak.exe --seconds 300 --keys 100000 --threads 4 --read-pct 20 --vmin 64 --vmax 256 --report baseline\p2-batch1\soak_stop8_300.txt > baseline\p2-batch1\soak_stop8_300_log.txt 2>&1
