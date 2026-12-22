// ============================================================================
// 文件: include/lsm/async_io.h
// 模块: 批量异步读接口（平台无关抽象）
// 职责: 为 SST 预取/compaction 流水线提供"一次提交多笔读、稍后统一收割"的
//   异步 I/O 抽象，隐藏平台差异。
//
// 设计要点:
//   - Submit/Wait 分离：提交后可先做 CPU 工作再等待，实现 I/O 与计算重叠。
//   - Request 用 RandomAccessFile* 而非裸 fd/HANDLE，业务层不感知平台；
//     user_data 是调用方标签，Wait 原样返回用于对账。
//   - 平台实现按编译期选择：Linux io_uring（src/async_io_uring.cpp）、
//     Windows OVERLAPPED（src/async_io_win.cpp）；平台判断收敛在 port/CMake。
// 性能相关: 批量提交把 N 次同步 pread 的系统调用/等待摊薄，配合
//   PrefetchDataBlocks 把随机读转顺序流水，降低读延迟与 compaction 停顿。
// 注意事项: buf 内存与 Request 中文件对象须存活到对应完成事件收割之后；
//   同一实例的 Submit/Wait 由调用方串行化（非线程安全接口）。
// ============================================================================
#pragma once
#include <cstdint>
#include <memory>
#include <vector>
#include "lsm/env.h"
#include "lsm/status.h"

namespace lsm {

    // ============================================================================
    // AsyncIOBackend：批量异步读
    //
    // 平台实现：
    //   - Linux:   io_uring（src/async_io_uring.cpp）
    //   - Windows: overlapped I/O（src/async_io_win.cpp）
    //
    // 关键设计：
    //   - Request 是纯聚合类型（无用户构造函数），支持 Request{...} 花括号初始化
    //   - 用 RandomAccessFile* 而非 raw fd/HANDLE，主框架不感知平台
    //   - Submit 和 Wait 分开，让调用方可以 Submit 后做别的事再 Wait
    // ============================================================================
    class AsyncIOBackend {
    public:
        // 单笔读请求（纯聚合类型，支持花括号初始化）。
        struct Request {
            RandomAccessFile* file = nullptr;  // 目标文件；须存活到完成收割后
            uint64_t          offset = 0;      // 文件内起始偏移（字节）
            void* buf = nullptr;               // 接收缓冲；容量须 >= len，收割前不可动
            size_t            len = 0;         // 期望读取字节数
            uint64_t          user_data = 0;   // 调用方标签，Wait 原样返回用于对账
        };

        virtual ~AsyncIOBackend() = default;

        // 功能: 批量提交读请求（非阻塞语义：入队即返回，不等 I/O 完成）。
        // 参数: reqs 本批请求。返回: 提交是否成功。
        // 失败语义: 实现必须在返回失败前排空全部已进内核的在飞请求
        //   （WR-D2），因此 Submit 返回后调用方即可安全释放缓冲；
        //   失败时 completed 结果不可用，调用方应放弃本批。
        // 线程安全: 同一实例须由调用方串行化 Submit/Wait。
        virtual Status Submit(const std::vector<Request>& reqs) = 0;

        // 功能: 阻塞等待本批完成，输出其 user_data 与各自 Status。
        // 参数: n 调用方预期收割笔数；completed 输出实际完成标签；statuses
        //   输出一一对应的结果（读失败/短读在对应元素上报）。
        // 返回: 若 n 与实际提交数不匹配，返回 InvalidArgument，但必须先排空
        //   整批；结果向量尽可能包含所有实际完成的请求。
        // 失败语义: 输出分配失败、收割错误或 n 不匹配时，返回前仍须排空
        //   全部在飞请求。返回后调用方可安全释放所有 Request 缓冲。
        // 线程安全: 同 Submit；completed/statuses 下标一一对应。
        virtual Status Wait(unsigned n,
            std::vector<uint64_t>* completed,
            std::vector<Status>* statuses) = 0;

        // 进程级默认后端（按平台编译期选定的实现）；返回裸指针，所有权在库内。
        static AsyncIOBackend* Default();
    };

} // namespace lsm