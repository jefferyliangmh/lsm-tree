// ============================================================================
// 文件: benchmarks/bench_disk_raw.cpp
// 模块: 本机文件系统写入/持久化基准（工具层，不代表 LSM 内部 I/O）
//
// 所有写入均处理短写/EINTR，校验 Sync/Close/删除结果；精确写入请求字节数，
// 多线程吞吐以总完成字节/真实并发 wall time 计算，不累加各线程平均吞吐。
// 延迟分位数使用 nearest-rank。计时边界：顺序写含 Write+Sync，不含 Open/Close；
// fsync latency 含 4KiB Write+Sync；并发 wall time 含各线程写入和最终 Sync。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#ifdef _WIN32
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
static double Seconds(Clock::time_point t) {
    return std::chrono::duration<double>(Clock::now() - t).count();
}
struct RawFile {
#ifdef _WIN32
    HANDLE h = INVALID_HANDLE_VALUE;
    bool Open(const fs::path& p) {
        h = ::CreateFileW(p.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_SEQUENTIAL_SCAN, nullptr);
        return h != INVALID_HANDLE_VALUE;
    }
    bool Write(const char* data, size_t size) {
        size_t offset = 0;
        while (offset < size) {
            const DWORD request = static_cast<DWORD>(std::min<size_t>(
                size - offset, (std::numeric_limits<DWORD>::max)()));
            DWORD written = 0;
            if (!::WriteFile(h, data + offset, request, &written, nullptr) || written == 0)
                return false;
            offset += written;
        }
        return true;
    }
    bool Sync() { return ::FlushFileBuffers(h) != 0; }
    bool Close() {
        if (h == INVALID_HANDLE_VALUE) return true;
        const bool ok = ::CloseHandle(h) != 0;
        h = INVALID_HANDLE_VALUE;
        return ok;
    }
#else
    int fd = -1;
    bool Open(const fs::path& p) {
        fd = ::open(p.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        return fd >= 0;
    }
    bool Write(const char* data, size_t size) {
        size_t offset = 0;
        while (offset < size) {
            const ssize_t n = ::write(fd, data + offset, size - offset);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) return false;
            offset += static_cast<size_t>(n);
        }
        return true;
    }
    bool Sync() { return ::fdatasync(fd) == 0; }
    bool Close() {
        if (fd < 0) return true;
        const bool ok = ::close(fd) == 0;
        fd = -1;
        return ok;
    }
#endif
};
static bool Remove(const fs::path& p) {
    std::error_code ec;
    fs::remove(p, ec);
    return !ec;
}
static uint64_t NearestRank(const std::vector<uint64_t>& sorted, double p) {
    const size_t rank = std::max<size_t>(1,
        static_cast<size_t>(std::ceil(p * static_cast<double>(sorted.size()))));
    return sorted[std::min(sorted.size() - 1, rank - 1)];
}
static void Latency(const char* label, std::vector<uint64_t> samples) {
    if (samples.empty()) {
        std::printf("[%s] unavailable (zero samples)\n", label);
        return;
    }
    std::sort(samples.begin(), samples.end());
    std::printf("[%s] n=%zu p50=%llu p95=%llu p99=%llu max=%llu ns method=nearest_rank\n",
        label, samples.size(),
        static_cast<unsigned long long>(NearestRank(samples, 0.50)),
        static_cast<unsigned long long>(NearestRank(samples, 0.95)),
        static_cast<unsigned long long>(NearestRank(samples, 0.99)),
        static_cast<unsigned long long>(samples.back()));
}
static bool Sequential(const fs::path& path, uint64_t total, size_t block,
    bool durable, double* elapsed) {
    RawFile file;
    if (!file.Open(path)) return false;
    std::vector<char> buffer(block, 'x');
    const auto start = Clock::now();
    uint64_t written = 0, since_sync = 0;
    bool ok = true;
    while (written < total) {
        const size_t chunk = static_cast<size_t>(std::min<uint64_t>(block, total - written));
        if (!file.Write(buffer.data(), chunk)) { ok = false; break; }
        written += chunk;
        since_sync += chunk;
        if (durable && since_sync >= 1024 * 1024) {
            if (!file.Sync()) { ok = false; break; }
            since_sync = 0;
        }
    }
    if (ok && (!durable || since_sync != 0) && !file.Sync()) ok = false;
    *elapsed = Seconds(start);
    if (!file.Close()) ok = false;
    if (!Remove(path)) ok = false;
    return ok && written == total && *elapsed > 0.0;
}
int main(int argc, char** argv) {
    const uint64_t total_mib = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : 256;
    const int threads = argc > 2 ? std::atoi(argv[2]) : 4;
    if (total_mib < 1 || total_mib > 65536 || threads < 1 || threads > 256 ||
        total_mib > std::numeric_limits<uint64_t>::max() / (1024 * 1024)) {
        std::fprintf(stderr, "usage: %s [total_MiB:1..65536] [threads:1..256]\n", argv[0]);
        return 2;
    }
    const uint64_t total = total_mib * 1024 * 1024;
    fs::path root;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_disk_raw_bench", &root, &ec)) {
        std::fprintf(stderr, "cannot create exclusive disk benchmark directory: %s\n", ec.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup cleanup(root);
    std::printf("[disk-raw] total_bytes=%llu threads=%d units=MiB(1024^2)\n",
        static_cast<unsigned long long>(total), threads);

    for (size_t block : {4096u, 65536u, 1048576u, 4194304u}) {
        double elapsed = 0.0;
        if (!Sequential(root / "buffered.tmp", total, block, false, &elapsed)) {
            std::fprintf(stderr, "buffered sequential failed block=%zu\n", block);
            return 1;
        }
        std::printf("[buffered] block=%zu bytes=%.3f MiB seconds=%.3f MiB/s=%.1f\n",
            block, static_cast<double>(total) / (1024.0 * 1024.0), elapsed,
            static_cast<double>(total) / (1024.0 * 1024.0) / elapsed);
    }
    for (size_t block : {65536u, 1048576u}) {
        double elapsed = 0.0;
        if (!Sequential(root / "durable.tmp", total, block, true, &elapsed)) {
            std::fprintf(stderr, "durable sequential failed block=%zu\n", block);
            return 1;
        }
        std::printf("[durable] block=%zu bytes=%.3f MiB seconds=%.3f MiB/s=%.1f "
            "sync_interval=1MiB\n", block,
            static_cast<double>(total) / (1024.0 * 1024.0), elapsed,
            static_cast<double>(total) / (1024.0 * 1024.0) / elapsed);
    }

    {
        RawFile file;
        const fs::path path = root / "latency.tmp";
        if (!file.Open(path)) return 1;
        std::vector<char> payload(4096, 'z');
        std::vector<uint64_t> samples;
        samples.reserve(2000);
        for (int i = 0; i < 2000; ++i) {
            const auto start = Clock::now();
            if (!file.Write(payload.data(), payload.size()) || !file.Sync()) {
                std::fprintf(stderr, "latency write/sync failed at %d\n", i);
                return 1;
            }
            samples.push_back(static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count()));
        }
        if (!file.Close() || !Remove(path)) return 1;
        Latency("write4K+sync", std::move(samples));
    }

    {
        std::atomic<int> ready{0};
        std::atomic<bool> start{false};
        std::vector<std::thread> workers;
        std::vector<int> ok(static_cast<size_t>(threads), 1);
        std::vector<uint64_t> assigned(static_cast<size_t>(threads), 0);
        std::atomic<int> finished{0};
        const uint64_t base = total / static_cast<uint64_t>(threads);
        const uint64_t rem = total % static_cast<uint64_t>(threads);
        for (int t = 0; t < threads; ++t) {
            assigned[static_cast<size_t>(t)] = base + (static_cast<uint64_t>(t) < rem ? 1u : 0u);
            workers.emplace_back([&, t] {
                RawFile file;
                const fs::path path = root / ("mt" + std::to_string(t) + ".tmp");
                if (!file.Open(path)) ok[static_cast<size_t>(t)] = false;
                std::vector<char> buffer(65536, 'w');
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                uint64_t written = 0, since_sync = 0;
                while (ok[static_cast<size_t>(t)] && written < assigned[static_cast<size_t>(t)]) {
                    const size_t chunk = static_cast<size_t>(std::min<uint64_t>(
                        buffer.size(), assigned[static_cast<size_t>(t)] - written));
                    if (!file.Write(buffer.data(), chunk)) {
                        ok[static_cast<size_t>(t)] = false;
                        break;
                    }
                    written += chunk;
                    since_sync += chunk;
                    if (since_sync >= 1024 * 1024) {
                        if (!file.Sync()) ok[static_cast<size_t>(t)] = false;
                        since_sync = 0;
                    }
                }
                if (ok[static_cast<size_t>(t)] && since_sync != 0 && !file.Sync())
                    ok[static_cast<size_t>(t)] = false;
                if (written != assigned[static_cast<size_t>(t)]) ok[static_cast<size_t>(t)] = false;
                finished.fetch_add(1, std::memory_order_release);
                if (!file.Close()) ok[static_cast<size_t>(t)] = false;
                if (!Remove(path)) ok[static_cast<size_t>(t)] = false;
            });
        }
        while (ready.load(std::memory_order_acquire) != threads) std::this_thread::yield();
        const auto begin = Clock::now();
        start.store(true, std::memory_order_release);
        while (finished.load(std::memory_order_acquire) != threads) std::this_thread::yield();
        const double wall = Seconds(begin);
        for (auto& worker : workers) worker.join();
        uint64_t completed = 0;
        bool all_ok = true;
        for (int t = 0; t < threads; ++t) {
            completed += assigned[static_cast<size_t>(t)];
            all_ok = all_ok && ok[static_cast<size_t>(t)];
        }
        if (!all_ok || completed != total || wall <= 0.0) {
            std::fprintf(stderr, "concurrent durable write failed\n");
            return 1;
        }
        std::printf("[concurrent-durable] threads=%d bytes=%llu wall_seconds=%.3f "
            "aggregate_MiB/s=%.1f sync_interval=1MiB\n",
            threads, static_cast<unsigned long long>(completed), wall,
            static_cast<double>(completed) / (1024.0 * 1024.0) / wall);
    }
    fs::remove_all(root, ec);
    return ec ? 1 : 0;
}
