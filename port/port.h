#pragma once
// ============================================================================
// 文件: port/port.h
// 模块: 平台层（唯一的平台选择入口）
// 职责: 按编译目标选择平台原语头，向业务层提供统一的 lsm::port 接口。
//
// 设计要点（架构约束）:
//   - 平台判断只允许出现在本文件与 CMakeLists.txt；业务代码不写
//     #ifdef _WIN32，也不直接 include port_win.h / port_posix.h。
//   - 平台差异被收敛为两类：常量/类型映射（port_win.h / port_posix.h）
//     与实现文件选择（CMake 按平台编译 env_win.cpp 或 env_posix.cpp、
//     async_io_win.cpp 或 async_io_uring.cpp）。
//   - 不支持的平台在预处理期直接 #error，避免带着未定义原语静默编译。
// 注意事项: 新增平台须同时扩展本文件的分支与 CMake 的源文件选择。
// ============================================================================
// 平台分派: Windows → Win32 原语；Linux/macOS → POSIX 原语；其余报错。
#if defined(_WIN32)
#include "port/port_win.h"
#elif defined(__linux__) || defined(__APPLE__)
#include "port/port_posix.h"
#else
#error "Unsupported platform: only Linux, Windows, macOS are supported"
#endif

// 128 位原子 lock-free 特化（x86-64 cmpxchg16b；内部自含平台分支与回退）。
#include "port/atomic128.h"