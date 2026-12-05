@echo off
build-msvc\lsm_p1_test.exe > baseline\p2-batch1\p1_rerun.txt 2>&1
echo exit=%errorlevel% >> baseline\p2-batch1\p1_rerun.txt
