#pragma once
// ============================================================================
// 文件: port/port_win.h
// 模块: 平台层（Windows 平台原语映射）
// 职责: 声明 Windows 侧的路径编码转换、句柄类型别名、物理内存查询
//   与自旋让出（CpuRelax）。
//
// 文件路径需 UTF-8 std::string ↔ UTF-16 LPCWSTR 转换。
// 文件句柄类型是 HANDLE。
//
// 这些声明只经 port/port.h 引入，业务代码不得直接 include 本文件。
// 转换函数与 PhysicalMemoryBytes 的定义在 env_win.cpp；CpuRelax 是内联的，
// Windows 写路径经 port.h 使用。
// 注意事项: 转换函数定义在 env_win.cpp 的 lsm::port（匿名命名空间外），
//   必须保持外部链接，否则其他编译单元链接报 LNK2019。
// ============================================================================
#include <windows.h>
#include <cstdint>
#include <string>

namespace lsm {
	namespace port {

		// UTF-8 ↔ UTF-16 转换（Win32 W 系列 API 只收宽字符）。
		// 纯函数可并发；空串/非法编码返回空串。定义见 env_win.cpp。
		std::wstring Utf8ToWide(const std::string& utf8);
		std::string  WideToUtf8(const std::wstring& wide);

		// 物理内存总量（字节）。GlobalMemoryStatusEx 查询；失败返回 0。
		// 供 lsm_tune 调参工具按内存规模推导 block cache 容量。纯查询，可并发。
		// 定义见 env_win.cpp（外部链接）。
		uint64_t PhysicalMemoryBytes();

		// 文件句柄类型：Windows 用 HANDLE（对应 POSIX 的 int fd）。
		using FileHandle = HANDLE;

		// 自旋等锁时让出执行端口。对应 POSIX pause。
		inline void CpuRelax() noexcept { YieldProcessor(); }

	} // namespace port
} // namespace lsm