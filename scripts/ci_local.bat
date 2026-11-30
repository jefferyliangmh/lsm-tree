@echo off
rem ============================================================================
rem File: scripts/ci_local.bat  (A.2 local CI pipeline, Windows/MSVC matrix)
rem Steps: configure -> build all -> ctest (incl. test_p1 format guard)
rem        -> lsm_tune quick smoke. Any failure blocks the commit hook.
rem Usage: scripts\ci_local.bat   (self-locates project root)
rem Exit:  0 = all green; 1 = a step failed ([CI] FAIL marker in output).
rem NOTE:  keep this file ASCII-only: cmd.exe parses .bat in the OEM codepage
rem        and UTF-8 Chinese comments corrupt the parser. Chinese docs live in
rem        docs/ and the shell scripts instead.
rem ============================================================================
setlocal
cd /d "%~dp0.."

echo [CI] step 1/4: cmake configure
"D:\Program Files\CMake\bin\cmake.exe" -S . -B build-msvc
if errorlevel 1 goto :fail

echo [CI] step 2/4: build all targets (Release)
call build-msvc\build_p1.bat
if errorlevel 1 goto :fail

echo [CI] step 3/4: ctest (all regressions)
"D:\Program Files\CMake\bin\ctest.exe" --test-dir build-msvc -C Release --output-on-failure
if errorlevel 1 goto :fail

echo [CI] step 4/4: lsm_tune quick smoke
if not exist out\ci mkdir out\ci
build-msvc\Release\lsm_tune.exe --mode quick --db-root out\ci\tune_db --out out\ci\tune_smoke.json
if errorlevel 1 goto :fail

echo [CI] PASS: configure + build + regressions + tune smoke
exit /b 0

:fail
echo [CI] FAIL: see output above for the failing step
exit /b 1