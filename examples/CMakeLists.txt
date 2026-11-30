# ============================================================================
# examples/CMakeLists.txt —— 下游独立工程（A.6 集成验收路径）
#
# 本文件模拟"第三方项目按库集成 lsm"：不引用源码树，只靠 find_package
# 从安装前缀解析 lsm::lsm 导入目标。用法：
#   cmake --install <lsm构建目录> --config Release --prefix <安装前缀>
#   cmake -S examples -B <示例构建目录> -DCMAKE_PREFIX_PATH=<安装前缀>
#   cmake --build <示例构建目录> --config Release
#
# 注意：主工程内 -DLSM_BUILD_EXAMPLES=ON 时，hello_lsm 由根 CMakeLists 直接
# 以别名目标构建（冒烟路径），不会走到本文件；本文件只在独立配置时生效。
# ============================================================================
cmake_minimum_required(VERSION 3.20)
project(hello_lsm LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 从安装前缀解析包配置（lsmConfig.cmake → lsmTargets.cmake → lsm::lsm）。
# 版本约束 2.0：SameMajorVersion 策略下任何 2.x 均满足。
find_package(lsm 2.0 REQUIRED)

add_executable(hello_lsm hello_lsm.cpp)
target_link_libraries(hello_lsm PRIVATE lsm::lsm)

# MSVC：源码与执行字符集统一 UTF-8（与主工程口径一致，中文注释必需）。
if(MSVC)
    target_compile_options(hello_lsm PRIVATE /utf-8)
    target_compile_definitions(hello_lsm PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN)
endif()