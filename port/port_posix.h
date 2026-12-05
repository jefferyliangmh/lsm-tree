#pragma once
// ============================================================================
// 文件: port/port_posix.h
// 模块: 平台层（POSIX 平台原语常量映射，Linux 和 macOS 共用）
// 职责: 把 open/mode 等系统常量收敛为 lsm::port 命名，供 env_posix.cpp 使用；
//       另声明物理内存查询与自旋让出 CpuRelax（写路径等锁时用）。
//
// 设计要点: 业务代码只见 port::kOpen* 常量，不见 O_* 平台宏；平台差异
//   （如 macOS 无 O_DIRECT）在此处一次性抹平，只经 port/port.h 引入。
// 注意：macOS 没有 O_DIRECT，kOpenDirectIO 自动降为 0。
// ============================================================================
#include <cstdint>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace lsm {
	namespace port {

		// 打开标志：直接映射 POSIX open(2) 的 O_* 位（语义见 man open）。
		constexpr int kOpenReadOnly = O_RDONLY;              // 只读
		constexpr int kOpenWriteCreate = O_WRONLY | O_CREAT; // 只写，不存在则创建
		constexpr int kOpenReadWriteCreate = O_RDWR | O_CREAT; // 读写，不存在则创建
		constexpr int kOpenAppend = O_APPEND;                // 追加定位
		constexpr int kOpenTruncate = O_TRUNC;               // 打开即清空

		// Linux 有 O_DIRECT；macOS 没有，降为 0（等价于不用直接 I/O）。
		// 分支: 按宏是否存在做能力降级，调用方无需感知平台差异。
#ifdef O_DIRECT
		constexpr int kOpenDirectIO = O_DIRECT;
#else
		constexpr int kOpenDirectIO = 0;
#endif

		// 默认文件权限 0644 = rw-r--r--（属主可读写，其他人只读），
		// 新建 WAL/SST/LOCK 文件统一用此权限。
		constexpr mode_t kDefaultFileMode = 0644;

		// 物理内存总量（字节）。sysconf(_SC_PHYS_PAGES × _SC_PAGESIZE)；
		// 任一项不可用返回 0。供 lsm_tune 调参工具推导 block cache 容量。
		// 定义见 env_posix.cpp（外部链接）。纯查询，可并发。
		uint64_t PhysicalMemoryBytes();

		// 让出执行端口，自旋等锁时避免占满流水线。x86 用 pause。
		inline void CpuRelax() noexcept {
#if defined(__i386__) || defined(__x86_64__)
			asm volatile("pause" ::: "memory");
#else
			asm volatile("" ::: "memory");
#endif
		}
	} // namespace port
} // namespace lsm