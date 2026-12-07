@echo off
rem 用 vswhere 定位 Visual Studio 安装目录，避免硬编码盘符/版本路径
rem （本机 VS 在 D: 盘，旧脚本硬编码 C:\Program Files\... 会失败）。
set "VSPATH="
for /f "usebackq tokens=*" %%i in (`"%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe" -latest -property installationPath`) do set "VSPATH=%%i"
if not defined VSPATH set "VSPATH=%ProgramFiles%\Microsoft Visual Studio\18\Enterprise"
call "%VSPATH%\VC\Auxiliary\Build\vcvars64.bat"
if errorlevel 1 exit /b 1
cmake -G Ninja -S . -B build-msvc -DCMAKE_BUILD_TYPE=Release
if errorlevel 1 exit /b 1
cmake --build build-msvc
