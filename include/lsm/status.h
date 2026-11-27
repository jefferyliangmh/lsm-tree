// ============================================================================
// 文件: include/lsm/status.h
// 模块: 错误码与状态对象
// 职责: 为全库提供统一的轻量返回值类型 Status（错误码 + 可选消息）。
//
// 设计要点:
//   - 成功路径零开销：默认构造即 OK，不分配字符串。
//   - 错误路径才构造消息字符串；热点函数（Get/Put）按值返回，靠移动/RVO。
//   - kBusy 表示可重试的瞬时冲突（如轮转期间 memtable 已被他人替换），
//     与 IOError（需人工介入）语义不同。
// 性能相关: 无锁、无堆分配（OK 时），可放心用于每次读写调用的返回值。
// 注意事项: 枚举值的顺序与 ToString 的名称数组一一对应，新增错误码必须
//           同步扩展该数组，否则越界。
// ============================================================================
#pragma once
#include <cstdint>
#include <string>
#include <string_view>

namespace lsm {

// 错误码。数值顺序与 Status::ToString 中的名称表严格对应，不可重排。
//   kOk              成功
//   kNotFound        键不存在 / 文件不存在（Get 命中 tombstone 也返回它）
//   kCorruption      数据损坏：CRC 校验失败、格式非法、队列状态意外
//   kIOError         底层 I/O 失败：读写盘、fsync、目录操作、锁获取
//   kInvalidArgument 调用方参数非法（选项越界、offset 超范围等）
//   kBusy            瞬时冲突，可重试（如轮转竞争）
enum class Code : uint8_t {
    kOk = 0, kNotFound, kCorruption, kIOError, kInvalidArgument, kBusy
};

// 轻量状态对象：错误码 + 可选诊断消息。按值传递/返回。
// 线程安全: 构造后不可变（无 setter），同一对象可多线程只读共享；
//           各自的局部 Status 互不干扰。
class Status {
public:
    Status() noexcept = default;
    // 功能: 用错误码与消息构造。参数: c 错误码；m 诊断消息（可空）。
    Status(Code c, std::string m = {}) : code_(c), msg_(std::move(m)) {}

    // 以下为各错误码的工厂方法。m 为可选诊断消息（如系统错误描述）。
    // OK 路径不分配堆内存；错误路径把 string_view 拷贝成自有字符串。
    static Status OK() noexcept { return {}; }
    static Status NotFound(std::string_view m = {}) { return {Code::kNotFound, std::string(m)}; }
    static Status Corruption(std::string_view m = {}) { return {Code::kCorruption, std::string(m)}; }
    static Status IOError(std::string_view m = {}) { return {Code::kIOError, std::string(m)}; }
    static Status InvalidArgument(std::string_view m = {}) { return {Code::kInvalidArgument, std::string(m)}; }

    bool ok()           const noexcept { return code_ == Code::kOk; }          // 是否成功
    bool IsNotFound()   const noexcept { return code_ == Code::kNotFound; }    // 是否"不存在"
    bool IsCorruption() const noexcept { return code_ == Code::kCorruption; }  // 是否数据损坏
    Code code()         const noexcept { return code_; }                       // 原始错误码
    const std::string& message() const noexcept { return msg_; }               // 诊断消息（可为空）

    // 功能: 拼出 "错误名[: 消息]" 的可读文本，用于日志与异常信息。
    // 注意: 名称数组下标直接用 code_，枚举新增时必须同步扩表。
    std::string ToString() const {
        static const char* n[] = {"OK","NotFound","Corruption","IOError","InvalidArgument","Busy"};
        std::string s(n[static_cast<int>(code_)]);
        if (!msg_.empty()) { s += ": "; s += msg_; }
        return s;
    }

private:
    Code        code_ = Code::kOk;  // 错误码；默认 OK。构造后不变，只读共享安全
    std::string msg_;               // 诊断消息；OK 时为空（零分配）。构造后不变
};

} // namespace lsm
