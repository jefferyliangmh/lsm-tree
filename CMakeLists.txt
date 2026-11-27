# ============================================================================
# 文件: CMakeLists.txt
# 模块: 顶层构建脚本（lsm_tree_v2）
# 职责: 定义静态库 lsm、6 个测试目标、8 个基准目标与调参工具 lsm_tune；平台分派、
#       SIMD 编译单元局部指令集、UTF-8 源码编码保障。
#
# 设计要点:
#   - 平台判断约束: 全仓库只允许 port/port.h 与本文件出现平台分支；
#     业务代码不写 #ifdef _WIN32。这里按 WIN32/UNIX 选择 env/async_io
#     实现文件（env_win+async_io_win 或 env_posix+async_io_uring）。
#   - SIMD 运行时分派架构: 主库不加全局 /arch 或 -march（保证老 CPU
#     可运行）；AVX2 实现放独立编译单元（hash_avx2_msvc.cpp /
#     compare_avx2_msvc.cpp）仅对单元局部开 /arch:AVX2；SSE4.2 CRC
#     用 MSVC 内联函数无需开关。运行时 CPUID 检测（crc32c.h /
#     hash_avx2.h 的 SlowResolve）自动选择或回退软件路径。
#   - /utf-8 必须: 源码含中文注释（UTF-8 无 BOM），MSVC 默认按本地
#     代码页解释源码会报 C4819 甚至误编译；/utf-8 同时指定源码与
#     执行字符集为 UTF-8。GCC/Clang 默认 UTF-8 无需开关。
#   - 目标构成: lsm(静态库) + lsm_test/lsm_crc32c_test/lsm_hash_test/
#     lsm_concurrent_write_test/lsm_p1_test/lsm_test_advanced(测试，
#     注册 CTest) + lsm_bench/lsm_bench_mt/lsm_crc32c_bench/
#     lsm_hash_bench/lsm_bench_amp/lsm_bench_memtable/
#     lsm_bench_external/lsm_bench_write_contention(基准) +
#     lsm_tune(本机自动调参工具) +
#     lsm_bench_rocksdb(可选，找到 RocksDB 才构建)。
# 注意事项: 默认 Release（性能验收口径）；C++20 必须（atomic::wait 等）。
# ============================================================================
cmake_minimum_required(VERSION 3.20)

# 若安装了 gcc-toolset-13 且未显式指定编译器，则在 project() 之前优先选用 GCC 13
# （CentOS/RHEL 系统自带 GCC 8 不支持 C++20；必须在 project() 前设置，
#   否则编译器探测已按旧编译器完成）。
if(UNIX AND NOT APPLE)
    set(_gcc13_root "/opt/rh/gcc-toolset-13/root/usr/bin")
    if(NOT CMAKE_C_COMPILER AND EXISTS "${_gcc13_root}/gcc")
        set(CMAKE_C_COMPILER "${_gcc13_root}/gcc" CACHE FILEPATH "C compiler" FORCE)
    endif()
    if(NOT CMAKE_CXX_COMPILER AND EXISTS "${_gcc13_root}/g++")
        set(CMAKE_CXX_COMPILER "${_gcc13_root}/g++" CACHE FILEPATH "C++ compiler" FORCE)
    endif()
endif()

project(lsm_tree_v2 VERSION 2.0.0 LANGUAGES CXX)

# C++20 硬性要求: atomic::wait/notify（P1-2 自旋+park 等待）、
# std::span 等；关闭编译器扩展保证跨 MSVC/GCC/Clang 一致。
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
# 导出 compile_commands.json 供 clangd/分析工具使用。
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# 未指定构建类型时默认 Release: 性能验收口径必须是优化构建。
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

# ============================================================================
# 平台无关源文件
#
# 这些文件不含任何平台 #ifdef，只依赖 lsm/env.h 和 lsm/async_io.h 抽象接口。
# 平台判断全部集中在下方的 if(WIN32)/elseif(UNIX) 分派中。
# ============================================================================
add_library(lsm STATIC
    src/block.cpp
    src/block_cache.cpp
    src/compaction.cpp
    src/db.cpp
    src/metrics.cpp
    src/scheduler.cpp
    src/sstable.cpp
    src/version.cpp
    src/version_edit.cpp
    src/version_set.cpp
    src/wal.cpp
    src/crc32c_hw_sse42.cpp
    src/hash_avx2_msvc.cpp
    src/compare_avx2_msvc.cpp
)
target_include_directories(lsm PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${CMAKE_CURRENT_SOURCE_DIR}
)

# ============================================================================
# 平台相关源文件：唯一的平台判断点
# Windows → env_win（CreateFile/OVERLAPPED/FlushFileBuffers）+ async_io_win；
# POSIX  → env_posix（pread/pwrite/fdatasync）+ async_io_uring。
# ============================================================================
if(WIN32)
    target_sources(lsm PRIVATE
        src/env_win.cpp
        src/async_io_win.cpp
    )
    # NOMINMAX: 防 windows.h 的 min/max 宏破坏 std::min/max；
    # WIN32_LEAN_AND_MEAN: 裁剪 windows.h 减少编译负担。
    target_compile_definitions(lsm PRIVATE
        NOMINMAX
        WIN32_LEAN_AND_MEAN
    )
    if(MSVC)
        # /utf-8: 中文注释必需（否则 C4819 警告/编码误判）；/W4 高警告级别。
        target_compile_options(lsm PRIVATE /W4 /utf-8)
        target_compile_definitions(lsm PRIVATE _CRT_SECURE_NO_WARNINGS)
        # 阶段 7.1：硬件 CRC32C 在独立编译单元 src/crc32c_hw_sse42.cpp。
        # MSVC 的 _mm_crc32_* 内联函数无需 /arch 开关即可生成 crc32 指令；
        # 库其余部分保持基线指令集，无 SSE4.2 的 CPU 由 crc32c.h 的
        # SlowResolve 运行时分派自动降级软件路径。
        # 阶段 7.2：AVX2 Bloom 哈希在独立编译单元 src/hash_avx2_msvc.cpp，
        # 仅对该单元开启 /arch:AVX2（合法选项，已核对官方文档）；
        # 无 AVX2 的 CPU 由 hash_avx2.h 的 SlowResolve 自动降级标量。
        set_source_files_properties(src/hash_avx2_msvc.cpp PROPERTIES
            COMPILE_OPTIONS "/arch:AVX2"
        )
        # 阶段 7.3：AVX2 键比较独立编译单元，同样仅对该单元开 /arch:AVX2。
        set_source_files_properties(src/compare_avx2_msvc.cpp PROPERTIES
            COMPILE_OPTIONS "/arch:AVX2"
        )
    else()
        # MinGW（含从 Linux 交叉编译，见 cmake/mingw-w64-toolchain.cmake）。
        # 不能传 MSVC 开关（/W4 /utf-8 等），走 GCC 风格选项。
        target_compile_options(lsm PRIVATE -Wall -Wextra -Wpedantic -O3)
        find_package(Threads REQUIRED)
        target_link_libraries(lsm PUBLIC Threads::Threads)
    endif()

elseif(UNIX)
    target_sources(lsm PRIVATE
        src/env_posix.cpp
        src/async_io_uring.cpp
    )
    target_compile_options(lsm PRIVATE -Wall -Wextra -Wpedantic -O3)
    find_package(Threads REQUIRED)
    target_link_libraries(lsm PUBLIC Threads::Threads)

    # liburing 自动检测：找到则启用 io_uring，否则退化到 pread
    find_library(URING_LIB uring)
    if(URING_LIB)
        # HAS_LIBURING 为 PUBLIC: 使用方头文件也按此宏选择异步 I/O 声明。
        target_compile_definitions(lsm PUBLIC HAS_LIBURING=1)
        target_link_libraries(lsm PUBLIC ${URING_LIB})
        message(STATUS "liburing found: io_uring backend enabled (${URING_LIB})")
    else()
        message(STATUS "liburing not found: async I/O falls back to pread")
    endif()

else()
    # 其他平台直接失败: 平台层只有 win/posix 两套实现，不静默猜测。
    message(FATAL_ERROR "Unsupported platform: only Windows and POSIX (Linux/macOS) are supported")
endif()

# ============================================================================
# 测试和 benchmark 目标
#
# Windows 上同样需要 /utf-8，否则源文件里的中文注释会触发 C4819。
# 用函数封装避免重复。
# 原理: MSVC 无 BOM 时按系统 ANSI 代码页（如 GBK）解释源码，UTF-8 中文
# 字节序列会被误判——轻则 C4819 警告，重则吞掉后续字符改变语义。
# /utf-8 把源码与执行字符集都设为 UTF-8，与 GCC/Clang 默认行为对齐。
# ============================================================================
function(set_platform_options target)
    if(MSVC)
        target_compile_options(${target} PRIVATE /utf-8)
        target_compile_definitions(${target} PRIVATE
            NOMINMAX
            WIN32_LEAN_AND_MEAN
        )
    elseif(WIN32)
        # MinGW: GCC 默认 UTF-8，只需宏定义，不传 MSVC 开关。
        target_compile_definitions(${target} PRIVATE
            NOMINMAX
            WIN32_LEAN_AND_MEAN
        )
    endif()
endfunction()

enable_testing()

# ---------------------------------------------------------------------------
# 单元测试（全部注册 CTest，ctest 一键回归）
# ---------------------------------------------------------------------------
# 主回归套件: 核心功能 + 故障注入 + 恢复不变量。
add_executable(lsm_test tests/test_lsm.cpp)
target_link_libraries(lsm_test PRIVATE lsm)
set_platform_options(lsm_test)
add_test(NAME unit COMMAND lsm_test)

# CRC32C: 已知向量/软硬一致/增量/并发。
add_executable(lsm_crc32c_test tests/test_crc32c.cpp)
target_link_libraries(lsm_crc32c_test PRIVATE lsm)
set_platform_options(lsm_crc32c_test)
add_test(NAME crc32c COMMAND lsm_crc32c_test)

# BloomHash AVX2: 标量/SIMD 一致、Bloom 无假阴性。
add_executable(lsm_hash_test tests/test_hash_avx2.cpp)
target_link_libraries(lsm_hash_test PRIVATE lsm)
set_platform_options(lsm_hash_test)
add_test(NAME hash_avx2 COMMAND lsm_hash_test)

# 并发写专项: 组提交/轮转交错/并发删除。
add_executable(lsm_concurrent_write_test tests/test_concurrent_write.cpp)
target_link_libraries(lsm_concurrent_write_test PRIVATE lsm)
set_platform_options(lsm_concurrent_write_test)
add_test(NAME concurrent_write COMMAND lsm_concurrent_write_test)

# P1 验收: 含 SST/WAL 磁盘格式逐字节守护（case2/case5）。
add_executable(lsm_p1_test tests/test_p1.cpp)
target_link_libraries(lsm_p1_test PRIVATE lsm)
set_platform_options(lsm_p1_test)
add_test(NAME p1_write_path COMMAND lsm_p1_test)

# ---------------------------------------------------------------------------
# 基准测试（不注册 CTest: 耗时且输出是性能数据而非通过/失败）
# ---------------------------------------------------------------------------
# 单线程端到端基线（历史口径参照）。
add_executable(lsm_bench benchmarks/bench.cpp)
target_link_libraries(lsm_bench PRIVATE lsm)
set_platform_options(lsm_bench)

# 多线程端到端（P1 验收数据来源；接 ApplyP1Tuning 环境变量注入）。
add_executable(lsm_bench_mt benchmarks/bench_mt.cpp)
target_link_libraries(lsm_bench_mt PRIVATE lsm)
set_platform_options(lsm_bench_mt)

# CRC32C 软硬件吞吐对比。
add_executable(lsm_crc32c_bench benchmarks/bench_crc32c.cpp)
target_link_libraries(lsm_crc32c_bench PRIVATE lsm)
set_platform_options(lsm_crc32c_bench)

# Bloom 哈希批量吞吐对比。
add_executable(lsm_hash_bench benchmarks/bench_hash_avx2.cpp)
target_link_libraries(lsm_hash_bench PRIVATE lsm)
set_platform_options(lsm_hash_bench)

# 高级功能测试（虽在基准段定义，但注册为 CTest 用例）。
add_executable(lsm_test_advanced tests/test_advanced.cpp)
target_link_libraries(lsm_test_advanced PRIVATE lsm)
set_platform_options(lsm_test_advanced)
add_test(NAME advanced COMMAND lsm_test_advanced)

# 放大系数矩阵（WA/RA/SA/FPR × 4 种策略组合）。
add_executable(lsm_bench_amp benchmarks/bench_amplification.cpp)
target_link_libraries(lsm_bench_amp PRIVATE lsm)
set_platform_options(lsm_bench_amp)

# memtable 微观对比（skiplist vs append-only-simd）。
add_executable(lsm_bench_memtable benchmarks/bench_memtable.cpp)
target_link_libraries(lsm_bench_memtable PRIVATE lsm)
set_platform_options(lsm_bench_memtable)

# 与 RocksDB 二进制同一份负载代码，编译时链接本引擎（对比口径一致）。
add_executable(lsm_bench_external benchmarks/bench_external_compare.cpp)
target_link_libraries(lsm_bench_external PRIVATE lsm)
set_platform_options(lsm_bench_external)

# WAL 写争用矩阵（sync0/1 × t1/2/4/8，组提交聚合 vs fsync 上限）。
add_executable(lsm_bench_write_contention benchmarks/bench_write_contention.cpp)
target_link_libraries(lsm_bench_write_contention PRIVATE lsm)
set_platform_options(lsm_bench_write_contention)

# 本机自动调参工具: 分阶段坐标下降搜索最佳 Options，导出 JSON 推荐配置。
# OS/编译器名由构建系统注入宏（遵守"平台判断只在本文件"的架构约束，
# 工具源码内不写任何平台 #ifdef）；_CRT_SECURE_NO_WARNINGS 供 gmtime/strftime。
add_executable(lsm_tune benchmarks/lsm_tune.cpp)
target_link_libraries(lsm_tune PRIVATE lsm)
set_platform_options(lsm_tune)
if(WIN32)
    target_compile_definitions(lsm_tune PRIVATE LSM_TUNE_OS_NAME="windows")
else()
    target_compile_definitions(lsm_tune PRIVATE LSM_TUNE_OS_NAME="posix")
endif()
target_compile_definitions(lsm_tune PRIVATE
    LSM_TUNE_COMPILER="${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
if(MSVC)
    target_compile_definitions(lsm_tune PRIVATE _CRT_SECURE_NO_WARNINGS)
endif()

# 可选 RocksDB 对比目标: 系统装有 RocksDB 才构建（Debian: librocksdb-dev）。
# 同一份 bench_external_compare.cpp 加 COMPARE_ROCKSDB 宏切换适配层。
find_path(ROCKSDB_INCLUDE_DIR rocksdb/db.h)
find_library(ROCKSDB_LIBRARY rocksdb)
if(ROCKSDB_INCLUDE_DIR AND ROCKSDB_LIBRARY)
    add_executable(lsm_bench_rocksdb benchmarks/bench_external_compare.cpp)
    target_include_directories(lsm_bench_rocksdb PRIVATE ${ROCKSDB_INCLUDE_DIR})
    target_compile_definitions(lsm_bench_rocksdb PRIVATE COMPARE_ROCKSDB)
    target_link_libraries(lsm_bench_rocksdb PRIVATE ${ROCKSDB_LIBRARY})
    set_platform_options(lsm_bench_rocksdb)
    message(STATUS "RocksDB comparison benchmark enabled")
else()
    message(STATUS "RocksDB not found: lsm_bench_rocksdb will not be built")
endif()