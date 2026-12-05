@echo off
set LSM_MEMTABLE_BYTES=16777216
set LSM_MEMTABLE_ENTRIES=100000
build-msvc\lsm_bench_mt.exe 8 100000 200000 0 C:\Users\Home\AppData\Local\Temp\lsm_fin_r%1 0 > baseline\p2-batch1\fin_r%1.txt 2>&1
