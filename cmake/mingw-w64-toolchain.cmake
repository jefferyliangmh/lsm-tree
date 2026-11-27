# ============================================================================
# 文件: cmake/mingw-w64-toolchain.cmake
# 模块: Linux → Windows 交叉编译工具链（MinGW-w64）
# 职责: 在 Linux 主机上用 x86_64-w64-mingw32 工具链产出原生 Windows
#       二进制（性能测量必须原生文件系统；WSL /mnt/c 的 9p fsync 不落
#       真盘，交叉产物拷到 Windows 原生盘运行才有有效结论）。
#
# 用法: cmake -DCMAKE_TOOLCHAIN_FILE=cmake/mingw-w64-toolchain.cmake ...
# 注意事项: 走 CMakeLists 的 WIN32+非 MSVC 分支（GCC 风格选项，
#           不传 /utf-8 等 MSVC 开关）；SIMD 单元的 MSVC 局部 /arch
#           属性在该分支不生效，由运行时分派回退软件路径。
# ============================================================================

# 目标系统: 触发 CMake 的 WIN32 平台分派（选 env_win/async_io_win）。
set(CMAKE_SYSTEM_NAME Windows)
set(CMAKE_SYSTEM_PROCESSOR x86_64)
# MinGW-w64 交叉编译器三件套（C/C++/资源编译器）。
set(CMAKE_C_COMPILER x86_64-w64-mingw32-gcc)
set(CMAKE_CXX_COMPILER x86_64-w64-mingw32-g++)
set(CMAKE_RC_COMPILER x86_64-w64-mingw32-windres)
# 目标侧 sysroot: 库/头文件只在这里找（Debian/Ubuntu mingw-w64 包布局）。
set(CMAKE_FIND_ROOT_PATH /usr/x86_64-w64-mingw32)
# 程序（编译器等）在主机 PATH 找；库与头文件只在目标 sysroot 找——
# 防止误链主机 Linux 库进 Windows 二进制。
set(CMAKE_FIND_ROOT_PATH_MODE_PROGRAM NEVER)
set(CMAKE_FIND_ROOT_PATH_MODE_LIBRARY ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_INCLUDE ONLY)
