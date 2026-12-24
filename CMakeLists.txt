# ============================================================================
# 文件: CMakeLists.txt
# 模块: 顶层构建脚本（lsm_tree_v2）
# 职责: 定义静态库 lsm、单元/专项/恢复/数据完整性测试、性能基准与调参工具；
#       平台分派、SIMD 编译单元局部指令集、UTF-8 源码编码保障。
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
#   - 目标构成: lsm(静态库) + tests/ 下单元、并发、WAL/MANIFEST 恢复、快照、
#     Checkpoint、CompactionFilter、模型一致性、边界及数据完整性等测试目标
#     （均注册 CTest）+ benchmarks/ 下性能基准、压力/长稳、诊断和调参工具；
#     lsm_bench_ab 为可选目标，只有检测到 RocksDB 开发包才构建。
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

project(lsm_tree_v2 VERSION 2.0.0 LANGUAGES C CXX)

# A.6: 标准安装目录变量（include/lib/bin/cmake 等），install() 与
# INSTALL_INTERFACE 共用，保证下游 find_package 的路径可 relocate。
include(GNUInstallDirs)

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

# C.5: 内嵌压缩库源文件（third_party，优先使用，构建可复现、无外部依赖）。
#   系统已安装 liblz4/libzstd 时仍可用 find_package 覆盖（见下方检测逻辑）。
set(LSM_COMPRESSION_SOURCES "")
set(LSM_COMPRESSION_INCLUDE_DIRS "")
set(LSM_HAS_LZ4_LOCAL OFF)
set(LSM_HAS_ZSTD_LOCAL OFF)
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/lz4/lz4.c")
    list(APPEND LSM_COMPRESSION_SOURCES
        "${CMAKE_CURRENT_SOURCE_DIR}/third_party/lz4/lz4.c"
        "${CMAKE_CURRENT_SOURCE_DIR}/third_party/lz4/lz4hc.c")
    list(APPEND LSM_COMPRESSION_INCLUDE_DIRS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/lz4")
    set(LSM_HAS_LZ4_LOCAL ON)
endif()
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/zstd/zstd-1.5.5/lib")
    set(_zstd_root "${CMAKE_CURRENT_SOURCE_DIR}/third_party/zstd/zstd-1.5.5/lib")
    file(GLOB _zstd_sources
        "${_zstd_root}/common/*.c"
        "${_zstd_root}/compress/*.c"
        "${_zstd_root}/decompress/*.c"
        "${_zstd_root}/dictBuilder/*.c")
    # x86_64 汇编优化（HUF 解码 fast loop）：仅 UNIX 编译 .S（Windows 无此文件）。
    if(UNIX)
        file(GLOB _zstd_asm "${_zstd_root}/decompress/*.S")
        list(APPEND _zstd_sources ${_zstd_asm})
        enable_language(ASM)
    endif()
    list(APPEND LSM_COMPRESSION_SOURCES ${_zstd_sources})
    list(APPEND LSM_COMPRESSION_INCLUDE_DIRS
        "${_zstd_root}" "${_zstd_root}/common" "${_zstd_root}/dictBuilder")
    set(LSM_HAS_ZSTD_LOCAL ON)
endif()

add_library(lsm STATIC
    src/block.cpp
    src/block_cache.cpp
    src/compaction.cpp
    src/compression.cpp
    src/db.cpp
    src/db_iterator.cpp
    src/metrics.cpp
    src/scheduler.cpp
    src/sstable.cpp
    src/util/thread_pool.cpp
    src/version_edit.cpp
    src/version_set.cpp
    src/wal.cpp
    src/wal_completion.cpp
    src/wal_manifest_worker.cpp
    src/wal_recover.cpp
    src/crc32c_hw_sse42.cpp
    src/hash_avx2_msvc.cpp
    src/compare_avx2_msvc.cpp
    ${LSM_COMPRESSION_SOURCES}
)
# A.6: BUILD_INTERFACE/INSTALL_INTERFACE 双界面——源码树内用源目录，
# 安装后下游 find_package 拿到的是安装前缀下的 include（相对路径，可 relocate）。
target_include_directories(lsm PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
# A.6: 命名空间别名——源码内嵌（add_subdirectory）与 find_package 导入
# 两种集成方式统一写 lsm::lsm，下游 CMake 无需区分来源。
add_library(lsm::lsm ALIAS lsm)

# ============================================================================
# C.5: 压缩库自动检测（liblz4 / libzstd）
#
# 设计: 用 find_package/find_library 检测系统是否安装了 liblz4 / libzstd。
#   找到则定义 LSM_HAS_LZ4 / LSM_HAS_ZSTD 编译宏并链接对应库——原生库内部
#   利用 AVX2/BMI2/SSE4.2 等 CPU 硬件特性做极致优化（liblz4 的 SIMD match
#   finder + wildcopy；libzstd 的 FSE 熵编码 + binary tree match finder）。
#   缺失时 LZ4 走内置高性能实现（不依赖外部库），Zstd 回退不压缩。
#   压缩功能默认可用（内置 LZ4），不因库缺失而阻断构建。
# ============================================================================
option(LSM_ENABLE_LZ4 "Enable native liblz4 (falls back to built-in if not found)" ON)
option(LSM_ENABLE_ZSTD "Enable native libzstd (falls back to no-compression if not found)" ON)
# 后台 compaction/flush 诊断日志（[BG-DIAG]/[COMPACT-DIAG]/[PURGE-DIAG]）：
# 开发期定位调度冻结用，默认关闭（Release 不再无条件打印到 stderr）。
option(LSM_BG_DIAG "Enable background compaction/flush diagnostic logging" OFF)
if(LSM_BG_DIAG)
    target_compile_definitions(lsm PRIVATE LSM_BG_DIAG)
endif()

if(LSM_ENABLE_LZ4)
    find_package(lz4 CONFIG QUIET)

    # Exported target names differ between LZ4 distributions. The upstream
    # CMake package exports the LZ4:: namespace (shared/static variants);
    # some packages also provide lz4::lz4. Select only a target that exists.
    set(_lsm_lz4_target "")
    foreach(_candidate IN ITEMS
        LZ4::lz4_shared
        LZ4::lz4_static
        LZ4::lz4
        lz4::lz4
    )
        if(TARGET ${_candidate})
            set(_lsm_lz4_target ${_candidate})
            break()
        endif()
    endforeach()

    if(_lsm_lz4_target)
        target_link_libraries(lsm PRIVATE ${_lsm_lz4_target})
        target_compile_definitions(lsm PRIVATE LSM_HAS_LZ4)
        message(STATUS "C.5: native liblz4 enabled via ${_lsm_lz4_target}")
    else()
        # A config package may set lz4_FOUND without exporting the target
        # name expected by this project. Fall back to the portable
        # header/library pair before using the vendored or scalar backend.
        find_path(LSM_LZ4_INCLUDE_DIR NAMES lz4.h)
        find_library(LSM_LZ4_LIBRARY NAMES lz4)
        if(LSM_LZ4_INCLUDE_DIR AND LSM_LZ4_LIBRARY)
            target_include_directories(lsm PRIVATE ${LSM_LZ4_INCLUDE_DIR})
            target_link_libraries(lsm PRIVATE ${LSM_LZ4_LIBRARY})
            target_compile_definitions(lsm PRIVATE LSM_HAS_LZ4)
            message(STATUS "C.5: native liblz4 enabled via find_path/find_library")
        elseif(LSM_HAS_LZ4_LOCAL)
            target_include_directories(lsm PRIVATE ${LSM_COMPRESSION_INCLUDE_DIRS})
            target_compile_definitions(lsm PRIVATE LSM_HAS_LZ4)
            message(STATUS "C.5: using vendored liblz4 (third_party/lz4)")
        else()
            message(STATUS "C.5: liblz4 not found: using built-in high-performance LZ4 (scalar)")
        endif()
    endif()
endif()

if(LSM_ENABLE_ZSTD)
    find_package(zstd CONFIG QUIET)
    if(zstd_FOUND)
        if(TARGET zstd::libzstd)
            target_link_libraries(lsm PRIVATE zstd::libzstd)
        elseif(TARGET zstd::libzstd_shared)
            target_link_libraries(lsm PRIVATE zstd::libzstd_shared)
        elseif(TARGET zstd::libzstd_static)
            target_link_libraries(lsm PRIVATE zstd::libzstd_static)
        endif()
        target_compile_definitions(lsm PRIVATE LSM_HAS_ZSTD)
        message(STATUS "C.5: libzstd found (native Zstd with FSE+tANS entropy coding enabled)")
    elseif(LSM_HAS_ZSTD_LOCAL)
        target_include_directories(lsm PRIVATE ${LSM_COMPRESSION_INCLUDE_DIRS})
        target_compile_definitions(lsm PRIVATE LSM_HAS_ZSTD)
        message(STATUS "C.5: using vendored libzstd (third_party/zstd)")
    else()
        message(STATUS "C.5: libzstd not found: Zstd compression disabled (LZ4 still available)")
    endif()
endif()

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
    # 128 位原子走 port/atomic128.h 平台特化（x86-64 cmpxchg16b 内联 + mutex
    # 回退），不依赖 libatomic——无需额外链接。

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

# 生产化 B.1: WAL 恢复策略三模式专项（尾部半写/中部损坏/序列乱序/DB 级停点）。
add_executable(lsm_wal_recovery_test tests/test_wal_recovery.cpp)
target_link_libraries(lsm_wal_recovery_test PRIVATE lsm)
set_platform_options(lsm_wal_recovery_test)
add_test(NAME wal_recovery COMMAND lsm_wal_recovery_test)

# 生产化 B.2: WriteOptions 按批 sync 专项（fsync 故障注入/混合并发/缓冲落盘）。
add_executable(lsm_write_options_test tests/test_write_options.cpp)
target_link_libraries(lsm_write_options_test PRIVATE lsm)
set_platform_options(lsm_write_options_test)
add_test(NAME write_options COMMAND lsm_write_options_test)

# sync_wal 预算刷盘与多写者组提交。严格每批 fsync 仍由既有用例覆盖。
add_executable(lsm_sync_budget_test tests/test_sync_budget.cpp)
target_link_libraries(lsm_sync_budget_test PRIVATE lsm)
set_platform_options(lsm_sync_budget_test)
add_test(NAME sync_budget COMMAND lsm_sync_budget_test)

# L0 文件过多时先合并最新的一批，仍留在 L0。守护覆盖写/删除不被旧值盖住。
add_executable(lsm_intra_l0_test tests/test_intra_l0.cpp)
target_link_libraries(lsm_intra_l0_test PRIVATE lsm)
set_platform_options(lsm_intra_l0_test)
add_test(NAME intra_l0 COMMAND lsm_intra_l0_test)

# L0 健康时不为 immutable 队列到 2 的每个 Put 睡 1ms。
add_executable(lsm_l0_slowdown_test tests/test_l0_slowdown.cpp)
target_link_libraries(lsm_l0_slowdown_test PRIVATE lsm)
set_platform_options(lsm_l0_slowdown_test)
add_test(NAME l0_slowdown COMMAND lsm_l0_slowdown_test)

# WAL Commit strict pipeline：完成 token 与预留式 bounded descriptor queue 独立协议测试。
add_executable(lsm_wal_completion_test tests/test_wal_completion.cpp src/wal_completion.cpp)
target_include_directories(lsm_wal_completion_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
set_platform_options(lsm_wal_completion_test)
add_test(NAME wal_completion COMMAND lsm_wal_completion_test)

add_executable(lsm_wal_manifest_worker_test tests/test_wal_manifest_worker.cpp src/wal_completion.cpp src/wal_manifest_worker.cpp)
target_include_directories(lsm_wal_manifest_worker_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include ${CMAKE_CURRENT_SOURCE_DIR})
add_test(NAME wal_manifest_worker COMMAND lsm_wal_manifest_worker_test)


# WAL Commit pipeline integration: real Legacy/CAS Sync paths publish before waiting for MANIFEST.
add_executable(lsm_wal_pipeline_test tests/test_wal_pipeline.cpp)
target_link_libraries(lsm_wal_pipeline_test PRIVATE lsm)
set_platform_options(lsm_wal_pipeline_test)
add_test(NAME wal_pipeline COMMAND lsm_wal_pipeline_test)

# 生产化 B.5: MANIFEST 恢复策略专项（尾部半写备份+截断/中部损坏拒开/备份失败）。
add_executable(lsm_manifest_recovery_test tests/test_manifest_recovery.cpp)
target_link_libraries(lsm_manifest_recovery_test PRIVATE lsm)
set_platform_options(lsm_manifest_recovery_test)
add_test(NAME manifest_recovery COMMAND lsm_manifest_recovery_test)

# 生产化 B.6: 只读打开模式专项（零文件改动/写接口拒绝/与读写实例并存）。
add_executable(lsm_read_only_test tests/test_read_only.cpp)
target_link_libraries(lsm_read_only_test PRIVATE lsm)
set_platform_options(lsm_read_only_test)
add_test(NAME read_only COMMAND lsm_read_only_test)

# 生产化 B.3: 读快照专项（快照读旧值/多快照阶梯/最底层墓碑遮蔽/RAII 防泄漏）。
add_executable(lsm_snapshot_test tests/test_snapshot.cpp)
target_link_libraries(lsm_snapshot_test PRIVATE lsm)
set_platform_options(lsm_snapshot_test)
add_test(NAME snapshot COMMAND lsm_snapshot_test)

# 生产化 B.4: 检查点专项（独立打开/硬链接共享/归并重启不误删/复制回退/拒绝路径）。
add_executable(lsm_checkpoint_test tests/test_checkpoint.cpp)
target_link_libraries(lsm_checkpoint_test PRIVATE lsm)
set_platform_options(lsm_checkpoint_test)
add_test(NAME checkpoint COMMAND lsm_checkpoint_test)

# 生产化 A.5: 崩溃注入矩阵。worker 是独立子进程（在注入点 _exit(3) 模拟掉电），
# 不注册 CTest；驱动 lsm_crash_test 逐模式拉起 worker 并重开校验，注册为 crash。
add_executable(lsm_crash_worker tests/crash_worker.cpp)
target_link_libraries(lsm_crash_worker PRIVATE lsm)
set_platform_options(lsm_crash_worker)

add_executable(lsm_crash_test tests/test_crash.cpp)
target_link_libraries(lsm_crash_test PRIVATE lsm)
set_platform_options(lsm_crash_test)
add_test(NAME crash COMMAND lsm_crash_test $<TARGET_FILE:lsm_crash_worker>)

# 固定桶延迟直方图与采样口径单元测试（不依赖 DB I/O）。
add_executable(lsm_metrics_test tests/test_metrics.cpp)
target_link_libraries(lsm_metrics_test PRIVATE lsm)
set_platform_options(lsm_metrics_test)
add_test(NAME metrics COMMAND lsm_metrics_test)

# DB 级测量集成测试：验证真实后台 Flush/Compaction 阶段确实执行并产生样本。
add_executable(lsm_metrics_integration_test tests/test_metrics_integration.cpp)
target_link_libraries(lsm_metrics_integration_test PRIVATE lsm)
set_platform_options(lsm_metrics_integration_test)
add_test(NAME metrics_integration COMMAND lsm_metrics_integration_test)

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

add_executable(lsm_bench_wb benchmarks/bench_wb.cpp)
target_link_libraries(lsm_bench_wb PRIVATE lsm)
set_platform_options(lsm_bench_wb)

# Strict WAL MANIFEST ready-prefix A/B: same durability contract, configurable batch cap.
add_executable(lsm_bench_wal_manifest_batch benchmarks/bench_wal_manifest_batch.cpp)
target_link_libraries(lsm_bench_wal_manifest_batch PRIVATE lsm)
set_platform_options(lsm_bench_wal_manifest_batch)

add_executable(lsm_bench_read_amp benchmarks/bench_read_amp.cpp)
target_link_libraries(lsm_bench_read_amp PRIVATE lsm)
set_platform_options(lsm_bench_read_amp)

add_executable(lsm_bench_range_rt_read benchmarks/bench_range_rt_read.cpp)
target_link_libraries(lsm_bench_range_rt_read PRIVATE lsm)
set_platform_options(lsm_bench_range_rt_read)

# A/B 对比基准：本库 vs RocksDB。
# RocksDB 位置优先级：
#   1. 显式 -DROCKSDB_ROOT=<目录>（该目录下 include/rocksdb 与 librocksdb.a/.so）；
#   2. 仓库内 Windows 构建布局（rocksdb/include + rocksdb/build/Release/rocksdb.lib）；
#   3. 系统 librocksdb（apt install librocksdb-dev）。
# 三处都没有就跳过，避免无 RocksDB 的环境链接失败。
# Linux 本地（WSL 手编 RocksDB）：cmake -DROCKSDB_ROOT=/path/to/rocksdb-src ...
set(ROCKSDB_ROOT "" CACHE PATH
    "RocksDB 源码/构建根目录（含 include/rocksdb 与 librocksdb.a/.so）")
find_path(LSM_AB_ROCKSDB_INCLUDE rocksdb/db.h
    HINTS "${ROCKSDB_ROOT}/include"
          "${CMAKE_CURRENT_SOURCE_DIR}/rocksdb/include"
    PATHS /usr/include /usr/local/include)
find_library(LSM_AB_ROCKSDB_LIB NAMES rocksdb
    HINTS "${ROCKSDB_ROOT}"
          "${ROCKSDB_ROOT}/lib"
          "${CMAKE_CURRENT_SOURCE_DIR}/rocksdb/build/Release"
          "${CMAKE_CURRENT_SOURCE_DIR}/rocksdb/build"
    PATHS /usr/lib /usr/local/lib /usr/lib/x86_64-linux-gnu)
if(LSM_AB_ROCKSDB_INCLUDE AND LSM_AB_ROCKSDB_LIB)
    add_executable(lsm_bench_ab benchmarks/bench_ab_rocksdb.cpp)
    target_include_directories(lsm_bench_ab PRIVATE ${LSM_AB_ROCKSDB_INCLUDE})
    target_link_libraries(lsm_bench_ab PRIVATE lsm ${LSM_AB_ROCKSDB_LIB})
    if(WIN32)
        target_link_libraries(lsm_bench_ab PRIVATE rpcrt4 shlwapi)
    else()
        # RocksDB 头文件依赖 libstdc++ 间接导出 uint64_t（GCC 13+ 不再保证），
        # 强制前置 include <cstdint> 兜底（幂等，无副作用）。
        target_compile_options(lsm_bench_ab PRIVATE -include cstdint)
    endif()
    set_platform_options(lsm_bench_ab)
    message(STATUS "lsm_bench_ab: RocksDB include=${LSM_AB_ROCKSDB_INCLUDE} lib=${LSM_AB_ROCKSDB_LIB}")
else()
    message(STATUS "RocksDB not found: lsm_bench_ab will not be built")
endif()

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

# ValueType 枚举扩展后的排序语义守护测试
add_executable(lsm_value_type_test tests/test_value_type_semantics.cpp)
target_link_libraries(lsm_value_type_test PRIVATE lsm)
set_platform_options(lsm_value_type_test)
add_test(NAME value_type_semantics COMMAND lsm_value_type_test)

# Compaction Filter / TTL 丢弃裁决测试
add_executable(lsm_compaction_filter_test tests/test_compaction_filter.cpp)
target_link_libraries(lsm_compaction_filter_test PRIVATE lsm)
set_platform_options(lsm_compaction_filter_test)
add_test(NAME compaction_filter COMMAND lsm_compaction_filter_test)

# 前缀迭代器测试
add_executable(lsm_prefix_iterator_test tests/test_prefix_iterator.cpp)
target_link_libraries(lsm_prefix_iterator_test PRIVATE lsm)
set_platform_options(lsm_prefix_iterator_test)
add_test(NAME prefix_iterator COMMAND lsm_prefix_iterator_test)

# 全局 memtable 内存预算（write_buffer_size）测试
add_executable(lsm_write_buffer_test tests/test_write_buffer.cpp)
target_link_libraries(lsm_write_buffer_test PRIVATE lsm)
set_platform_options(lsm_write_buffer_test)
add_test(NAME write_buffer COMMAND lsm_write_buffer_test)

# Direct I/O 读路径测试
add_executable(lsm_direct_io_test tests/test_direct_io.cpp)
target_link_libraries(lsm_direct_io_test PRIVATE lsm)
set_platform_options(lsm_direct_io_test)
add_test(NAME direct_io COMMAND lsm_direct_io_test)

# 模型一致性全面测试（随机增删改查 + 参考模型 + 重启 + 运行期调参）
add_executable(lsm_model_consistency_test tests/test_model_consistency.cpp)
target_link_libraries(lsm_model_consistency_test PRIVATE lsm)
set_platform_options(lsm_model_consistency_test)
add_test(NAME model_consistency COMMAND lsm_model_consistency_test)

# 边界用例：自定义 MergeOperator + DeleteRange 边界 + 迭代器 Seek 回退
add_executable(lsm_edge_cases_test tests/test_edge_cases.cpp)
target_link_libraries(lsm_edge_cases_test PRIVATE lsm)
set_platform_options(lsm_edge_cases_test)
add_test(NAME edge_cases COMMAND lsm_edge_cases_test)

# 块压缩 round-trip：LZ4/Zstd 压缩获利、回退、各尺寸一致性
add_executable(lsm_compression_test tests/test_compression.cpp)
target_link_libraries(lsm_compression_test PRIVATE lsm)
set_platform_options(lsm_compression_test)
add_test(NAME compression COMMAND lsm_compression_test)

# MPSC 无锁队列单元测试（WAL 组提交改造前置）
add_executable(lsm_mpsc_queue_test tests/test_mpsc_queue.cpp)
target_link_libraries(lsm_mpsc_queue_test PRIVATE lsm)
set_platform_options(lsm_mpsc_queue_test)
add_test(NAME mpsc_queue COMMAND lsm_mpsc_queue_test)

# 运维工具冒烟：status / disk / backup / dump / watch 的退出码和输出。
add_executable(lsm_ops_test tests/test_ops_tool.cpp)
target_link_libraries(lsm_ops_test PRIVATE lsm)
set_platform_options(lsm_ops_test)
add_test(NAME ops_tool COMMAND lsm_ops_test $<TARGET_FILE:lsm_ops> $<TARGET_FILE:lsm_dump>)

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


# 前台 Put-only 测量观测开销校准：关闭、热路径仅计数、1/64、1/1；维护在计时外。
add_executable(lsm_bench_metrics_overhead benchmarks/bench_metrics_overhead.cpp)
target_link_libraries(lsm_bench_metrics_overhead PRIVATE lsm)
set_platform_options(lsm_bench_metrics_overhead)

# 写路径 I/O 核算基准：引擎统计与 OS 进程 I/O 计数器双口径核算磁盘流量、
# 写放大与物理带宽占用（验证"~50%带宽"判断），并量化轮转/flush 分段成本。
add_executable(lsm_bench_io_account benchmarks/bench_io_account.cpp)
target_link_libraries(lsm_bench_io_account PRIVATE lsm)
set_platform_options(lsm_bench_io_account)

# flush 耗时分解基准：迭代+Add / Finish(文件Sync) / SyncDir / Open /
# MANIFEST Append+Sync 逐段计时，flush 重构方向筛选依据（先测后改）。
add_executable(lsm_bench_flush_breakdown benchmarks/bench_flush_breakdown.cpp)
target_link_libraries(lsm_bench_flush_breakdown PRIVATE lsm)
set_platform_options(lsm_bench_flush_breakdown)

# 慢态根因探测基准：连续大容量持久写逐窗口吞吐/Sync 耗时曲线，
# 区分 SSD 缓存耗尽/GC 导致的设备慢态与软件缺陷。
add_executable(lsm_bench_slow_state benchmarks/bench_slow_state.cpp)
set_platform_options(lsm_bench_slow_state)

# 本机磁盘物理写入性能基准（绕开引擎，直接平台文件 API）：顺序追加吞吐、
# 持久顺序写、fsync 延迟分布、多线程并发持久写。为写性能逼近物理上限提供参照。
add_executable(lsm_bench_disk_raw benchmarks/bench_disk_raw.cpp)
set_platform_options(lsm_bench_disk_raw)
if(MSVC)
    target_compile_definitions(lsm_bench_disk_raw PRIVATE _CRT_SECURE_NO_WARNINGS)
endif()

# 本机自动调参工具: 分阶段坐标下降搜索最佳 Options，导出 JSON 推荐配置。
# OS/编译器名由构建系统注入宏（遵守"平台判断只在本文件"的架构约束，
# 工具源码内不写任何平台 #ifdef）；_CRT_SECURE_NO_WARNINGS 供 gmtime/strftime。
add_executable(lsm_tune benchmarks/lsm_tune.cpp)
target_link_libraries(lsm_tune PRIVATE lsm)
set_platform_options(lsm_tune)

# 运维工具：status / watch / backup / disk / dump，文本和 JSON 同一套格式。
# lsm_dump 保留旧命令行，输出与 lsm_ops dump 相同。
add_executable(lsm_ops benchmarks/lsm_ops.cpp benchmarks/ops_tool.cpp)
target_link_libraries(lsm_ops PRIVATE lsm)
set_platform_options(lsm_ops)

# D.2: 属性导出。兼容入口，实现在 ops_tool.cpp。
add_executable(lsm_dump benchmarks/lsm_dump.cpp benchmarks/ops_tool.cpp)
target_link_libraries(lsm_dump PRIVATE lsm)
set_platform_options(lsm_dump)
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

# A.7 长稳测试框架: 可配时长/键空间/读写比/值分布的持续负载 + 周期采样
# RSS/句柄 + 全量键校验 + 重启校验。缺省 60s 冒烟档；1h/24h 档由命令行指定。
# 不注册 ctest（长稳档时长不可控，冒烟走 scripts/ci_local 或手动运行）。
add_executable(lsm_soak benchmarks/lsm_soak.cpp)
target_link_libraries(lsm_soak PRIVATE lsm)
set_platform_options(lsm_soak)
if(MSVC)
    target_compile_definitions(lsm_soak PRIVATE _CRT_SECURE_NO_WARNINGS)
endif()

# 写路径节点归因工具：单次诊断采集 + 可持久化的相对基准，不执行吞吐 A/B。
# 将配置时 Git SHA 与工具链信息固化到诊断程序，避免归档结果脱离构建来源。
execute_process(
    COMMAND git rev-parse --verify HEAD
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
    OUTPUT_VARIABLE LSM_PROFILE_GIT_COMMIT_SHA
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET
)
if(NOT LSM_PROFILE_GIT_COMMIT_SHA)
    set(LSM_PROFILE_GIT_COMMIT_SHA "unknown")
endif()
if(NOT CMAKE_BUILD_TYPE)
    set(LSM_PROFILE_BUILD_TYPE "multi-config/unspecified")
else()
    set(LSM_PROFILE_BUILD_TYPE "${CMAKE_BUILD_TYPE}")
endif()

add_executable(lsm_write_path_profile benchmarks/bench_write_path_profile.cpp)
target_link_libraries(lsm_write_path_profile PRIVATE lsm)
target_compile_definitions(lsm_write_path_profile PRIVATE
    LSM_PROFILE_GIT_COMMIT_SHA="${LSM_PROFILE_GIT_COMMIT_SHA}"
    LSM_PROFILE_COMPILER_ID="${CMAKE_CXX_COMPILER_ID}"
    LSM_PROFILE_COMPILER_VERSION="${CMAKE_CXX_COMPILER_VERSION}"
    LSM_PROFILE_BUILD_TYPE="${LSM_PROFILE_BUILD_TYPE}"
)
set_platform_options(lsm_write_path_profile)

# 同一构建元数据也注入真实写入性能基准，确保结果可追溯到完整提交与工具链。
target_compile_definitions(lsm_bench_write_contention PRIVATE
    LSM_PROFILE_GIT_COMMIT_SHA="${LSM_PROFILE_GIT_COMMIT_SHA}"
    LSM_PROFILE_COMPILER_ID="${CMAKE_CXX_COMPILER_ID}"
    LSM_PROFILE_COMPILER_VERSION="${CMAKE_CXX_COMPILER_VERSION}"
    LSM_PROFILE_BUILD_TYPE="${LSM_PROFILE_BUILD_TYPE}"
)
if(MSVC)
    target_compile_definitions(lsm_write_path_profile PRIVATE _CRT_SECURE_NO_WARNINGS)
endif()

# ============================================================================
# A.6: 安装与导出（下游按库集成的唯一入口）
#
# 安装布局（GNUInstallDirs）:
#   <prefix>/include/lsm/*.h        公共头文件
#   <prefix>/lib/lsm.lib|liblsm.a   静态库（随构建配置）
#   <prefix>/lib/cmake/lsm/         lsmConfig.cmake / lsmConfigVersion.cmake /
#                                   lsmTargets.cmake（find_package 入口）
# 下游用法（见 examples/hello_lsm 与 README）:
#   find_package(lsm 2.0 REQUIRED)
#   target_link_libraries(app PRIVATE lsm::lsm)
# 原理: install(EXPORT) 生成带命名空间的导入目标 lsm::lsm；Config 模板里
#   先 find_dependency(Threads)（POSIX 链接依赖）再 include Targets；
#   版本文件按 SameMajorVersion 兼容策略（2.x 互通，跨主版本拒绝）。
# 注意: 只安装库本体与头文件——测试/基准/调参工具不属于交付物。
# ============================================================================
include(CMakePackageConfigHelpers)

install(TARGETS lsm
    EXPORT lsmTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(DIRECTORY include/lsm
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    FILES_MATCHING PATTERN "*.h"
)
install(EXPORT lsmTargets
    FILE lsmTargets.cmake
    NAMESPACE lsm::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/lsm
)

# Config 入口模板: find_package(lsm) 时执行——先补齐链接依赖再加载导入目标。
configure_package_config_file(
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/lsmConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/lsmConfig.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/lsm
)
# 版本兼容性: SameMajorVersion——find_package(lsm 2.0) 接受任何 2.x。
write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/lsmConfigVersion.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)
install(FILES
    ${CMAKE_CURRENT_BINARY_DIR}/lsmConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/lsmConfigVersion.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/lsm
)

# ---------------------------------------------------------------------------
# A.6: 最小集成示例（独立工程，验证 find_package 全链路）
# 默认不随主构建编译（LSM_BUILD_EXAMPLES=OFF）——它既可在源码树内直接链接
# lsm::lsm 冒烟，也可在 install 后用 -DCMAKE_PREFIX_PATH=<prefix> 独立配置，
# 后者才是"下游按库集成"的真实验收路径（见 README 与验收脚本）。
# ---------------------------------------------------------------------------
option(LSM_BUILD_EXAMPLES "Build the hello_lsm integration example" OFF)
if(LSM_BUILD_EXAMPLES)
    add_executable(hello_lsm examples/hello_lsm.cpp)
    target_link_libraries(hello_lsm PRIVATE lsm::lsm)
    set_platform_options(hello_lsm)
endif()
add_executable(lsm_bench_read_scale benchmarks/bench_read_scale.cpp)
target_link_libraries(lsm_bench_read_scale PRIVATE lsm)
set_platform_options(lsm_bench_read_scale)

add_executable(lsm_wal_probe benchmarks/bench_wal_probe.cpp)
target_link_libraries(lsm_wal_probe PRIVATE lsm)
set_platform_options(lsm_wal_probe)
add_executable(lsm_write_l1 benchmarks/bench_write_l1.cpp)
target_link_libraries(lsm_write_l1 PRIVATE lsm)
set_platform_options(lsm_write_l1)
add_executable(lsm_mpsc_seq_probe benchmarks/bench_mpsc_seq_probe.cpp)
target_link_libraries(lsm_mpsc_seq_probe PRIVATE lsm)
set_platform_options(lsm_mpsc_seq_probe)
add_executable(lsm_fsync_batch_probe benchmarks/bench_fsync_batch_probe.cpp)
target_link_libraries(lsm_fsync_batch_probe PRIVATE lsm)
set_platform_options(lsm_fsync_batch_probe)
add_executable(lsm_manifest_sync_probe benchmarks/bench_manifest_sync_probe.cpp)
target_link_libraries(lsm_manifest_sync_probe PRIVATE lsm)
set_platform_options(lsm_manifest_sync_probe)
add_executable(lsm_bench_dual_sync benchmarks/bench_dual_sync.cpp)
target_link_libraries(lsm_bench_dual_sync PRIVATE lsm)
set_platform_options(lsm_bench_dual_sync)
add_executable(lsm_data_integrity tests/test_data_integrity.cpp)
target_link_libraries(lsm_data_integrity PRIVATE lsm)
set_platform_options(lsm_data_integrity)
add_test(NAME data_integrity COMMAND lsm_data_integrity)