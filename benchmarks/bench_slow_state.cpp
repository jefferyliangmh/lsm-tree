// ============================================================================
// 文件: benchmarks/bench_slow_state.cpp
// 模块: 连续持久写设备慢态探针
//
// 每个窗口写入精确目标字节并执行一次持久化；短写、EINTR、Sync、Close、
// 清理错误均判失败。总量不能被窗口整除时，最后一窗按剩余字节计吞吐。
// 输出窗口 MiB/s 和 Sync 延迟；前后半程比较仅是设备行为线索，不作因果证明。
// ============================================================================
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <string>
#include <vector>
#ifdef _WIN32
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif
using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
static double Ms(Clock::time_point t) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t).count();
}
struct OutputFile {
#ifdef _WIN32
    HANDLE h = INVALID_HANDLE_VALUE;
    bool Open(const fs::path& p) {
        h = ::CreateFileW(p.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_SEQUENTIAL_SCAN, nullptr);
        return h != INVALID_HANDLE_VALUE;
    }
    bool Write(const char* data, size_t bytes) {
        size_t off = 0;
        while (off < bytes) {
            const DWORD ask = static_cast<DWORD>(std::min<size_t>(
                bytes - off, (std::numeric_limits<DWORD>::max)()));
            DWORD done = 0;
            if (!::WriteFile(h, data + off, ask, &done, nullptr) || done == 0) return false;
            off += done;
        }
        return true;
    }
    bool Sync() { return ::FlushFileBuffers(h) != 0; }
    bool Close() {
        if (h == INVALID_HANDLE_VALUE) return true;
        const bool ok = ::CloseHandle(h) != 0; h = INVALID_HANDLE_VALUE; return ok;
    }
#else
    int fd = -1;
    bool Open(const fs::path& p) {
        fd = ::open(p.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644); return fd >= 0;
    }
    bool Write(const char* data, size_t bytes) {
        size_t off = 0;
        while (off < bytes) {
            const ssize_t n = ::write(fd, data + off, bytes - off);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) return false;
            off += static_cast<size_t>(n);
        }
        return true;
    }
    bool Sync() { return ::fdatasync(fd) == 0; }
    bool Close() {
        if (fd < 0) return true;
        const bool ok = ::close(fd) == 0; fd = -1; return ok;
    }
#endif
};
static bool Remove(const fs::path& p) {
    std::error_code ec; fs::remove(p, ec); return !ec;
}
static bool ParseBoundedU64(const char* text, uint64_t minimum,
    uint64_t maximum, uint64_t* value) {
    if (!text || !*text || !value) return false;
    for (const char* p = text; *p; ++p)
        if (*p < '0' || *p > '9') return false;
    errno = 0;
    char* end = nullptr;
    const unsigned long long parsed = std::strtoull(text, &end, 10);
    if (errno == ERANGE || end == text || *end != '\0' ||
        parsed < minimum || parsed > maximum) return false;
    *value = static_cast<uint64_t>(parsed);
    return true;
}
struct TempDirectoryGuard {
    fs::path path;
    bool Cleanup() {
        std::error_code ec;
        fs::remove_all(path, ec);
        return !ec;
    }
    ~TempDirectoryGuard() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
};
int main(int argc, char** argv) {
    uint64_t total_mib = 2048;
    uint64_t chunk_mib = 64;
    uint64_t block_kib = 1024;
    if (argc > 4 ||
        (argc > 1 && !ParseBoundedU64(argv[1], 1, 65536, &total_mib)) ||
        (argc > 2 && !ParseBoundedU64(argv[2], 1, 4096, &chunk_mib)) ||
        (argc > 3 && !ParseBoundedU64(argv[3], 1, 1024, &block_kib))) {
        std::fprintf(stderr, "usage: %s [total_MiB:1..65536] [window_MiB:1..4096] "
            "[block_KiB:1..1024]\n", argv[0]);
        return 2;
    }
    constexpr uint64_t kMiB = 1024ull * 1024ull;
    constexpr uint64_t kKiB = 1024ull;
    const uint64_t total_bytes = total_mib * kMiB;
    const uint64_t window_bytes = chunk_mib * kMiB;
    const size_t block_bytes = static_cast<size_t>(block_kib * kKiB);
    const fs::path root = fs::temp_directory_path() / ("lsm_slow_state-" +
        std::to_string(Clock::now().time_since_epoch().count()));
    std::error_code ec;
    if (!fs::create_directory(root, ec) || ec) {
        std::fprintf(stderr, "cannot exclusively create slow-state directory: %s\n",
            ec.message().c_str());
        return 1;
    }
    TempDirectoryGuard temp_directory{root};
    const fs::path path = root / "sustained.bin";
    OutputFile file;
    if (!file.Open(path)) return 1;
    std::vector<char> block(block_bytes, 's');
    std::vector<double> throughput, sync_ms;
    uint64_t written_total = 0;
    size_t chunk_index = 0;
    std::printf("[slow-state] total_MiB=%llu window_MiB=%llu block_KiB=%llu "
        "sync_per_window=1 units=MiB(1024^2)\n",
        static_cast<unsigned long long>(total_mib),
        static_cast<unsigned long long>(chunk_mib),
        static_cast<unsigned long long>(block_kib));
    while (written_total < total_bytes) {
        const uint64_t target = std::min(window_bytes, total_bytes - written_total);
        uint64_t written = 0;
        const auto write_begin = Clock::now();
        while (written < target) {
            const size_t n = static_cast<size_t>(std::min<uint64_t>(
                block.size(), target - written));
            if (!file.Write(block.data(), n)) {
                std::fprintf(stderr, "write failed at window=%zu bytes=%llu\n",
                    chunk_index, static_cast<unsigned long long>(written_total + written));
                file.Close(); return 1;
            }
            written += n;
        }
        const double write_ms = Ms(write_begin);
        if (!(write_ms > 0.0) || !std::isfinite(write_ms)) {
            std::fprintf(stderr, "write duration unavailable at window=%zu\n", chunk_index);
            file.Close(); return 1;
        }
        const auto sync_begin = Clock::now();
        if (!file.Sync()) {
            std::fprintf(stderr, "sync failed at window=%zu\n", chunk_index);
            file.Close(); return 1;
        }
        const double sync_elapsed_ms = Ms(sync_begin);
        if (!(sync_elapsed_ms > 0.0) || !std::isfinite(sync_elapsed_ms)) {
            std::fprintf(stderr, "sync duration unavailable at window=%zu\n", chunk_index);
            file.Close(); return 1;
        }
        const double window_mib = static_cast<double>(target) / kMiB;
        const double rate = window_mib / ((write_ms + sync_elapsed_ms) / 1000.0);
        throughput.push_back(rate);
        sync_ms.push_back(sync_elapsed_ms);
        written_total += written;
        std::printf("[window] index=%zu bytes=%llu cumulative_MiB=%.1f "
            "write_ms=%.2f sync_ms=%.2f MiB/s=%.1f\n",
            chunk_index, static_cast<unsigned long long>(written),
            static_cast<double>(written_total) / kMiB, write_ms, sync_elapsed_ms, rate);
        ++chunk_index;
    }
    bool ok = file.Close() && Remove(path);
    if (!ok || !temp_directory.Cleanup()) return 1;
    if (throughput.size() < 2) {
        std::printf("[summary] windows=%zu; insufficient windows for early/late decay comparison\n",
            throughput.size());
        return 0;
    }
    const size_t half = throughput.size() / 2;
    double first = 0.0, second = 0.0, max_sync = 0.0;
    for (size_t i = 0; i < half; ++i) first += throughput[i];
    for (size_t i = half; i < throughput.size(); ++i) second += throughput[i];
    for (double x : sync_ms) max_sync = std::max(max_sync, x);
    first /= static_cast<double>(half);
    second /= static_cast<double>(throughput.size() - half);
    if (!(first > 0.0) || !(second > 0.0) ||
        !std::isfinite(first) || !std::isfinite(second)) {
        std::fprintf(stderr, "early/late throughput comparison unavailable (non-positive mean)\n");
        return 1;
    }
    const double ratio = second / first;
    std::printf("[summary] windows=%zu first_half_MiB/s=%.1f second_half_MiB/s=%.1f "
        "late_early_ratio=%.3f max_sync_ms=%.2f\n",
        throughput.size(), first, second, ratio, max_sync);
    std::printf("[hint] %s\n", ratio < 0.7
        ? "sustained-write decay observed; device cache/GC is one possible cause"
        : "no >30% early-to-late throughput decay observed in this sample");
    return 0;
}
