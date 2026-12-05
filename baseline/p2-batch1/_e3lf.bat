@echo off
set LSM_WIN_LOCKFREE_READ=1
build-msvc\lsm_bench_mt.exe 8 100000 200000 0 C:\Users\Home\AppData\Local\Temp\lsm_e3lf_r%1 0 > baseline\p2-batch1\e3lf_r%1.txt 2>&1
