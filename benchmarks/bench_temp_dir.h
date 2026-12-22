// ============================================================================
// 文件: benchmarks/bench_temp_dir.h
// 模块: 基准测试临时目录生命周期
// 目的: 独占创建临时目录，只清理当前进程确实创建的目录。
// ============================================================================
#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <string>
#include <system_error>
#include <utility>
namespace bench {
namespace temp_dir_detail {
inline std::atomic<uint64_t>& Sequence() noexcept {
    static std::atomic<uint64_t> sequence{0};
    return sequence;
}
}
inline bool CreateUniqueDirectory(const std::filesystem::path& parent,
    const std::string& prefix, std::filesystem::path* created,
    std::error_code* error = nullptr) {
    namespace fs = std::filesystem;
    std::error_code ec;
    if (!created || prefix.empty() || parent.empty()) {
        ec = std::make_error_code(std::errc::invalid_argument);
        if (error) *error = ec;
        return false;
    }
    fs::create_directories(parent, ec);
    if (ec) { if (error) *error = ec; return false; }
    const fs::path canonical_parent = fs::canonical(parent, ec);
    if (ec || canonical_parent.empty() || canonical_parent == canonical_parent.root_path()) {
        if (!ec) ec = std::make_error_code(std::errc::permission_denied);
        if (error) *error = ec;
        return false;
    }
    for (unsigned attempt = 0; attempt < 128; ++attempt) {
        const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
        const auto sequence = temp_dir_detail::Sequence().fetch_add(1, std::memory_order_relaxed);
        const fs::path candidate = canonical_parent /
            (prefix + "-" + std::to_string(nonce) + "-" + std::to_string(sequence));
        ec.clear();
        if (fs::create_directory(candidate, ec)) {
            *created = candidate;
            if (error) error->clear();
            return true;
        }
        // create_directory returns false with a clear error_code when the directory
        // already exists; both that case and file_exists are safe collision retries.
        if (!ec || ec == std::errc::file_exists) continue;
        if (error) *error = ec;
        return false;
    }
    ec = std::make_error_code(std::errc::file_exists);
    if (error) *error = ec;
    return false;
}
inline bool CreateUniqueTempDirectory(const std::string& prefix,
    std::filesystem::path* created, std::error_code* error = nullptr) {
    return CreateUniqueDirectory(std::filesystem::temp_directory_path(), prefix, created, error);
}
inline bool CreateExclusiveDirectoryAtPath(const std::filesystem::path& requested,
    std::filesystem::path* created, std::error_code* error = nullptr) {
    namespace fs = std::filesystem;
    std::error_code ec;
    if (!created || requested.empty()) {
        ec = std::make_error_code(std::errc::invalid_argument);
        if (error) *error = ec;
        return false;
    }
    const fs::path normalized = requested.lexically_normal();
    const fs::path name = normalized.filename();
    if (name.empty() || name == "." || name == "..") {
        ec = std::make_error_code(std::errc::invalid_argument);
        if (error) *error = ec;
        return false;
    }
    fs::path parent = normalized.parent_path();
    if (parent.empty()) parent = ".";
    fs::create_directories(parent, ec);
    if (ec) { if (error) *error = ec; return false; }
    const fs::path canonical_parent = fs::canonical(parent, ec);
    if (ec || canonical_parent.empty() || canonical_parent == canonical_parent.root_path()) {
        if (!ec) ec = std::make_error_code(std::errc::permission_denied);
        if (error) *error = ec;
        return false;
    }
    const fs::path candidate = canonical_parent / name;
    if (!fs::create_directory(candidate, ec)) {
        if (!ec) ec = std::make_error_code(std::errc::file_exists);
        if (error) *error = ec;
        return false;
    }
    *created = candidate;
    if (error) error->clear();
    return true;
}
class ScopedDirectoryCleanup {
public:
    ScopedDirectoryCleanup() = default;
    explicit ScopedDirectoryCleanup(std::filesystem::path path) : path_(std::move(path)) {}
    ~ScopedDirectoryCleanup() {
        if (!path_.empty()) { std::error_code ec; std::filesystem::remove_all(path_, ec); }
    }
    ScopedDirectoryCleanup(const ScopedDirectoryCleanup&) = delete;
    ScopedDirectoryCleanup& operator=(const ScopedDirectoryCleanup&) = delete;
    void Reset(std::filesystem::path path) { path_ = std::move(path); }
    void Release() noexcept { path_.clear(); }
private:
    std::filesystem::path path_;
};
}
