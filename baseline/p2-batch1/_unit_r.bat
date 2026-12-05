@echo off
build-msvc\lsm_test.exe > baseline\p2-batch1\unit_ru10.txt 2>&1
echo exit=%errorlevel% >> baseline\p2-batch1\unit_ru10.txt
