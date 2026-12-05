#!/usr/bin/env bash
# lsm_dump 冒烟：--create-demo 建演示库（写+flush+compact）再只读导出全部属性。
set -u
cd "$(dirname "$0")/../.."
OUT=baseline/p2-batch1
printf '@echo off\r\nbuild-msvc\\lsm_dump.exe --create-demo C:\\Users\\Home\\AppData\\Local\\Temp\\lsm_dump_demo --all > baseline\\p2-batch1\\dump_smoke.txt 2>&1\r\n' > "$OUT/_dump_smoke.bat"
cmd //d //c "baseline\\p2-batch1\\_dump_smoke.bat"
echo "== dump smoke =="
cat "$OUT/dump_smoke.txt"