// ============================================================================
// 文件: src/async_io_win.cpp
// 模块: 平台层（AsyncIOBackend 的 Windows 实现）
// 职责: 用 OVERLAPPED 异步 I/O 实现「批量提交读、稍后统一收割」，
//   供 SST 预取 / compaction 流水线做 I/O 与计算重叠。
//
// 设计要点:
//   - Submit 对每笔请求发起 ReadFile(OVERLAPPED)：偏移写在各自 ov 内，
//     不依赖共享文件指针；句柄来自 RandomAccessFile::NativeHandle()
//     （env_win.cpp 的 FILE_FLAG_OVERLAPPED 句柄）。
//   - 完成通知走每请求独立 event + GetOverlappedResult 阻塞等待，
//     不绑定 IOCP——与 env_win.cpp 无锁读路径共用句柄时互不干扰。
//   - 一次只允许一个在飞批次（active_ 守卫）；Wait 总是收割整批。
//     n 不匹配时仍须先排空所有 OVERLAPPED，再报 InvalidArgument。
//   - Default() 返回 thread_local 实例：内部状态无锁，靠线程隔离保证
//     多线程 flush/compaction 并行时互不串扰（与 async_io_uring 对齐）。
// 性能相关: 批量提交让 N 笔读在设备端并行排队，摊薄同步 pread 的
//   逐笔等待；提交与收割之间调用方可插入 CPU 工作实现重叠。
// 注意事项: buf 与文件对象须存活到 Wait 之后；平台选择由 CMake 决定，
//   本文件不含业务级平台 #ifdef。
// ============================================================================

#include "lsm/async_io.h"

#include <windows.h>

#include <cstdio>
#include <cstring>

namespace lsm {

    namespace {

        // 单笔在飞请求的全部状态（Submit 填充，Wait 消费）。
        struct OverlappedContext {
            OVERLAPPED ov{};                        // 内核 I/O 状态块：偏移低/高 DWORD + 完成 event
            HANDLE event = nullptr;                 // 本请求专用完成事件（手动复位）；Wait 后关闭
            uint64_t user_data = 0;                 // 调用方标签，Wait 原样返回用于对账
            DWORD expected_bytes = 0;               // 期望读取字节数；收割时校验短读
            DWORD completed_bytes = 0;               // ReadFile 同步完成时实际读取字节数
            DWORD immediate_error = ERROR_SUCCESS;  // 提交阶段即失败的 Win32 错误码；SUCCESS=已受理
            bool pending = false;                   // ReadFile 返回 ERROR_IO_PENDING，尚未收割
        };

        // OVERLAPPED 批量异步读后端（thread_local 使用，内部不加锁）。
        class WinOverlappedAsyncIO : public AsyncIOBackend {
        public:
            // 析构兜底：取消并排空仍在飞的 OVERLAPPED，再关闭 event。
            // 不能只关 event；内核可能仍持有 OVERLAPPED 和调用方缓冲区。
            ~WinOverlappedAsyncIO() override {
                if (active_) {
                    CancelPending();
                    DrainPending();
                    CloseEvents();
                    requests_.clear();
                    active_ = false;
                } else {
                    CloseEvents();
                }
            }

            // 功能: 批量提交读请求（非阻塞：发起后立即返回，不等完成）。
            // 原理: 每笔请求独立 OVERLAPPED + event，ReadFile 返回
            //   ERROR_IO_PENDING 即已转后台，多笔读在设备端并行执行。
            // 参数: reqs 本批请求（buf/文件须存活到 Wait 后）。
            // 返回: OK=整批已受理（单笔失败记录在 immediate_error，Wait 时上报）。
            // 线程安全: 实例 thread_local，同线程内 Submit/Wait 须串行。
            Status Submit(const std::vector<Request>& reqs) override {
                // 分支: 上一批未收割 → 拒绝，防止状态覆盖/句柄泄漏。
                if (active_)
                    return Status(Code::kBusy, "overlapped batch already submitted");
                if (reqs.empty()) return Status::OK();

                contexts_.assign(reqs.size(), {});
                requests_.resize(reqs.size(), nullptr);
                active_ = true;

                // 循环: 逐笔发起异步读；单笔参数/句柄/发起失败只标记该笔
                // 错误并继续，不使整批提交失败（错误延迟到 Wait 逐笔上报）。
                for (size_t i = 0; i < reqs.size(); ++i) {
                    const auto& r = reqs[i];
                    requests_[i] = r.file ? r.file->NativeHandle() : nullptr;
                    auto& ctx = contexts_[i];
                    ctx.user_data = r.user_data;

                    // 分支: 参数校验——len 超过 DWORD 上限无法用 Win32 表达。
                    if (!r.file || !r.buf || r.len == 0 || r.len > MAXDWORD) {
                        ctx.immediate_error = ERROR_INVALID_PARAMETER;
                        continue;
                    }

                    HANDLE h = reinterpret_cast<HANDLE>(r.file->NativeHandle());
                    if (!h || h == INVALID_HANDLE_VALUE) {
                        ctx.immediate_error = ERROR_INVALID_HANDLE;
                        continue;
                    }

                    // 每请求手动复位 event：GetOverlappedResult 靠它等完成。
                    ctx.event = ::CreateEventW(nullptr, TRUE, FALSE, nullptr);
                    if (!ctx.event) {
                        ctx.immediate_error = ::GetLastError();
                        continue;
                    }
                    ctx.ov.hEvent = ctx.event;
                    ctx.expected_bytes = static_cast<DWORD>(r.len);
                    // 关键: 64 位偏移拆低/高 DWORD 随请求携带（pread 语义），
                    // 不触碰句柄共享文件指针，多笔并发读同一文件无需加锁。
                    ctx.ov.Offset = static_cast<DWORD>(r.offset);
                    ctx.ov.OffsetHigh = static_cast<DWORD>(r.offset >> 32);

                    DWORD bytes = 0;
                    BOOL ok = ::ReadFile(h, r.buf, ctx.expected_bytes, &bytes, &ctx.ov);
                    // 分支: 发起失败时 ERROR_IO_PENDING 是正常异步受理，
                    // 其余错误码才记为该笔提交失败。
                    if (!ok) {
                        const DWORD err = ::GetLastError();
                        if (err == ERROR_IO_PENDING) {
                            ctx.pending = true;
                        } else {
                            ctx.immediate_error = err;
                        }
                    } else {
                        ctx.completed_bytes = bytes;
                    }
                }
                return Status::OK();
            }

            // 功能: 阻塞收割整批完成结果，输出各笔 user_data 与 Status。
            // 原理: 按提交顺序对每笔 GetOverlappedResult(bWait=TRUE)——
            //   虽然串行等待，但所有 I/O 早已并行在飞，总耗时≈最慢一笔。
            // 参数: n 是调用方预期笔数；即使 n 不匹配也会收割整批，
            //   清理 event 后再返回 InvalidArgument。输出数组下标一一对应。
            // 返回: 收割操作本身的状态；单笔失败体现在 statuses 元素。
            // 线程安全: 同 Submit（thread_local + 调用方串行）。
            Status Wait(unsigned n,
                std::vector<uint64_t>* completed,
                std::vector<Status>* statuses) override {
                if (completed) completed->clear();
                if (statuses) statuses->clear();
                if (!active_)
                    return Status::InvalidArgument("no overlapped batch is active");

                const bool count_matches = n == contexts_.size();
                const bool valid_outputs = completed != nullptr && statuses != nullptr;
                bool collect_results = valid_outputs;
                bool allocation_failed = false;
                if (collect_results) {
                    try {
                        completed->reserve(contexts_.size());
                        statuses->reserve(contexts_.size());
                    } catch (...) {
                        // 分配失败不能提前返回：已提交的 I/O 仍可能写调用方缓冲。
                        collect_results = false;
                        allocation_failed = true;
                    }
                }

                // 无论 n 是否匹配、输出内存是否可分配，都必须逐笔排空整批。
                for (size_t i = 0; i < contexts_.size(); ++i) {
                    auto& ctx = contexts_[i];
                    DWORD error = ctx.immediate_error;
                    DWORD bytes = ctx.completed_bytes;
                    bool read_ok = error == ERROR_SUCCESS;

                    if (ctx.pending) {
                        HANDLE h = reinterpret_cast<HANDLE>(requests_[i]);
                        if (!::GetOverlappedResult(h, &ctx.ov, &bytes, TRUE)) {
                            error = ::GetLastError();
                            read_ok = false;
                        } else {
                            read_ok = true;
                        }
                        // GetOverlappedResult(bWait=TRUE) 返回时，该请求已终结，
                        // 成功与否都不再访问调用方缓冲。
                        ctx.pending = false;
                    }

                    if (!collect_results) continue;
                    try {
                        completed->push_back(ctx.user_data);
                        if (!read_ok) {
                            statuses->push_back(MakeIOError("async read failed", error));
                        } else if (bytes != ctx.expected_bytes) {
                            statuses->push_back(Status::IOError("short asynchronous read"));
                        } else {
                            statuses->push_back(Status::OK());
                        }
                    } catch (...) {
                        // 输出构造失败也不能中断剩余请求的排空。
                        collect_results = false;
                        completed->clear();
                        statuses->clear();
                    }
                }

                // 此时整批已终结，才能回收 event 并允许再次 Submit。
                CloseEvents();
                requests_.clear();
                active_ = false;

                if (!count_matches)
                    return Status::InvalidArgument(
                        "overlapped wait count differs from submitted batch");
                if (!valid_outputs)
                    return Status::InvalidArgument("null async I/O result vector");
                if (allocation_failed || !collect_results)
                    return Status(Code::kIOError);
                return Status::OK();
            }

        private:
            // 析构阶段先请求取消所有仍在飞请求，再等待其最终完成通知。
            // CancelIoEx 的 ERROR_NOT_FOUND 表示请求已完成/正在完成；仍需
            // GetOverlappedResult(TRUE) 确认该 OVERLAPPED 不再被内核访问。
            void CancelPending() noexcept {
                for (size_t i = 0; i < contexts_.size(); ++i) {
                    auto& ctx = contexts_[i];
                    if (!ctx.pending) continue;
                    HANDLE h = reinterpret_cast<HANDLE>(requests_[i]);
                    if (h && h != INVALID_HANDLE_VALUE)
                        (void)::CancelIoEx(h, &ctx.ov);
                }
            }

            // 无分配的排空路径，只在 active_ 批次终结之前调用。
            void DrainPending() noexcept {
                for (size_t i = 0; i < contexts_.size(); ++i) {
                    auto& ctx = contexts_[i];
                    if (!ctx.pending) continue;
                    HANDLE h = reinterpret_cast<HANDLE>(requests_[i]);
                    DWORD bytes = 0;
                    if (h && h != INVALID_HANDLE_VALUE)
                        (void)::GetOverlappedResult(h, &ctx.ov, &bytes, TRUE);
                    ctx.pending = false;
                }
            }

            // 功能: 格式化 "前缀: 错误码" 消息（仅数字码，不查系统文本）。
            static std::string MakeErrorMessage(const char* prefix, DWORD error) {
                char buf[128] = {};
                std::snprintf(buf, sizeof(buf), "%s: %lu", prefix, error);
                return buf;
            }

            // 把 Win32 错误码包装成 Status::IOError。
            static Status MakeIOError(const char* prefix, DWORD error) {
                return Status::IOError(MakeErrorMessage(prefix, error));
            }

            // 功能: 关闭全部完成 event 并清空上下文（Wait 收尾/析构兜底）。
            // 注意: 只能在整批 I/O 完成后调用——在飞期间关 event 会让内核
            //   向无效句柄发完成通知。
            void CloseEvents() {
                // 循环: 逐个回收非空 event 句柄；遍历完 contexts_ 即止。
                for (auto& ctx : contexts_) {
                    if (ctx.event) {
                        ::CloseHandle(ctx.event);
                        ctx.event = nullptr;
                    }
                }
                contexts_.clear();
            }

            std::vector<OverlappedContext> contexts_;  // 在飞批次各笔状态；下标=提交序号
            std::vector<void*> requests_;              // 各笔目标句柄缓存（收割时用）；不拥有所有权
            bool active_ = false;                      // 是否有未收割批次；仅本线程访问，无需原子
        };

    } // namespace

    // 功能: 返回本线程的默认异步后端。
    // 关键: 必须 thread_local——contexts_/active_ 等状态无锁，线程隔离
    //   保证 flush/compaction 并行时各自的批次互不串扰（与 uring 端对齐）。
    AsyncIOBackend* AsyncIOBackend::Default() {
        static thread_local WinOverlappedAsyncIO backend;
        return &backend;
    }

} // namespace lsm