@echo off
call "C:\Program Files\Microsoft Visual Studio\18\Enterprise\VC\Auxiliary\Build\vcvars64.bat"
if errorlevel 1 exit /b 1
cmake -G Ninja -S . -B build-msvc -DCMAKE_BUILD_TYPE=Release
if errorlevel 1 exit /b 1
cmake --build build-msvc
