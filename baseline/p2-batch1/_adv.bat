@echo off
build-msvc\lsm_test_advanced.exe > baseline\p2-batch1\adv_diag.txt 2>&1
echo exit=%errorlevel% >> baseline\p2-batch1\adv_diag.txt
