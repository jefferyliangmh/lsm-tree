// ============================================================================
// 文件: include/lsm/logger.h
// 模块: D.1 可观测日志接口
// 职责: 为引擎后台事件（错误/重试/截断/检查点/压缩回退）提供分级日志通道。
//
// 设计要点:
//   - 分级 INFO/WARN/ERROR；热路径零开销——仅在事件点调用，正常读写不触发。
//   - Options::logger 回调优先；未设回调时若 Options::log_path 非空则写文件；
//     两者都未设时回退 stderr（保持改造前行为，逐字节一致）。
//   - Logger 实现须自身线程安全（后台多线程并发调用）；回调内不得再入 DB
//     写接口，也不得销毁/触发所属 DB 析构。回调运行在 DB 自有后台线程上，
//     析构会 join 这些线程；从回调线程析构会形成 self-join。
// 注意事项: 本头文件只定义接口与工具，不含平台分支；文件 logger 用标准库。
// ============================================================================
#pragma once
#include <cstdio>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

namespace lsm {

    // 日志级别（数值越大越严重）。
    enum class LogLevel : int {
        kInfo = 0,    // 常规事件（检查点完成、压缩回退提示等）
        kWarn = 1,    // 可恢复异常（重试冷却触发、尾部截断等）
        kError = 2    // 后台失败（flush/compaction 错误、拒写保护态）
    };

    inline const char* LogLevelName(LogLevel level) noexcept {
        switch (level) {
        case LogLevel::kInfo: return "INFO";
        case LogLevel::kWarn: return "WARN";
        case LogLevel::kError: return "ERROR";
        }
        return "INFO";
    }

    // 日志回调：level + 已格式化消息（不含级别前缀与换行）。
    // 线程安全: 实现方保证；引擎从多个后台线程并发调用。
    using LoggerCallback = std::function<void(LogLevel, const std::string&)>;

    // 文件 logger：追加写指定路径，内部互斥保证多线程安全。
    // 打开失败时回退 stderr（不抛异常，构造期容错）。
    class FileLogger {
    public:
        explicit FileLogger(const std::string& path) {
            file_ = std::fopen(path.c_str(), "ab");
        }
        ~FileLogger() { if (file_) std::fclose(file_); }
        FileLogger(const FileLogger&) = delete;
        FileLogger& operator=(const FileLogger&) = delete;

        void Log(LogLevel level, const std::string& msg) {
            std::lock_guard<std::mutex> lk(mu_);
            std::FILE* out = file_ ? file_ : stderr;
            std::fprintf(out, "[lsm][%s] %s\n", LogLevelName(level), msg.c_str());
            std::fflush(out);
        }
        bool ok() const { return file_ != nullptr; }

    private:
        std::mutex mu_;
        std::FILE* file_ = nullptr;
    };

} // namespace lsm