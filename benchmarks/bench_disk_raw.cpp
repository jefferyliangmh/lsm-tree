// ============================================================================
// 文件: benchmarks/bench_disk_raw.cpp
// 模块: 本机磁盘物理写入性能基准（lsm_bench_disk_raw）
// 职责: 绕开 LSM 引擎，直接用平台文件 API 测量 SSD 的物理写入能力，
//   为「库写吞吐逼近磁盘物理上限」提供参照基准。
//
// 测量项:
//   1. 顺序追加吞吐（缓冲写，不逐次 fsync）: 块大小 4K/64K/1M/4M ×
//      用户态聚合 0/64K，写 256MiB 计 MB/s（页缓存吸收，代表内存+盘综合上限）。
//   2. 持久顺序写吞吐（每 1MiB 一次 FlushFileBuffers/fdatasync）:
//      代表「真实落盘」的顺序写上限——WAL 预算刷盘模式的物理参照。
//   3. fsync 延迟分布: 每次写 4K 后 fsync，采样 p50/p95/p99/max（µs），
//      代表严格每批落盘的物理延迟下限。
//   4. 多线程并发持久写: N 线程各自独立文件，每 1MiB fsync，合计 MB/s。
//
// 口径: 测试文件建在系统临时目录（与库基准同盘），结束即删；每项独立文件。
//   平台分支仅在本基准（工具层），库本体不受影响。
// 用法: lsm_bench_disk_raw [总MiB=256] [并发线程=4]
// ============================================================================
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

using Clock = std::chrono::steady_clock;
static double Secs(Clock::time_point t) {
    return std::chrono::duration<double>(Clock::now() - t).count();
}

// 平台文件写句柄封装（仅本基准用）。
struct RawFile {
#ifdef _WIN32
    HANDLE h = INVALID_HANDLE_VALUE;
    bool Open(const std::string& p) {
        h = ::CreateFileA(p.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_SEQUENTIAL_SCAN, nullptr);
        return h != INVALID_HANDLE_VALUE;
    }
    bool Write(const char* d, size_t n) {
        DWORD done = 0;
        return ::WriteFile(h, d, static_cast<DWORD>(n), &done, nullptr) && done == n;
    }
    bool Sync() { return ::FlushFileBuffers(h) != 0; }
    void Close() { if (h != INVALID_HANDLE_VALUE) ::CloseHandle(h); h = INVALID_HANDLE_VALUE; }
#else
    int fd = -1;
    bool Open(const std::string& p) { fd = ::open(p.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644); return fd >= 0; }
    bool Write(const char* d, size_t n) { return ::write(fd, d, n) == static_cast<ssize_t>(n); }
    bool Sync() { return ::fdatasync(fd) == 0; }
    void Close() { if (fd >= 0) ::close(fd); fd = -1; }
#endif
};

static void Latency(const char* tag, std::vector<uint64_t> s) {
    if (s.empty()) { std::printf("  [%s] no samples\n", tag); return; }
    std::sort(s.begin(), s.end());
    auto at = [&](double p) { return s[static_cast<size_t>(p * (s.size() - 1))]; };
    std::printf("  [%s] n=%zu p50=%llu p95=%llu p99=%llu max=%llu us\n", tag,
        s.size(), (unsigned long long)at(0.5), (unsigned long long)at(0.95),
        (unsigned long long)at(0.99), (unsigned long long)s.back());
}

int main(int argc, char** argv) {
    const size_t total_mib = argc > 1 ? std::strtoul(argv[1], nullptr, 10) : 256;
    const int threads = argc > 2 ? std::atoi(argv[2]) : 4;
    namespace fs = std::filesystem;
    const fs::path root = fs::temp_directory_path() / "lsm_disk_raw_bench";
    fs::remove_all(root);
    fs::create_directories(root);
    const size_t total = total_mib * 1024 * 1024;

    std::printf("=== Raw disk write benchmark (total=%zu MiB, threads=%d) ===\n",
        total_mib, threads);
    std::printf("  dir: %s\n", root.string().c_str());

    // 1. 缓冲顺序追加吞吐（不逐次 fsync，末尾一次 Sync）。
    std::printf("\n[1] Buffered sequential append (no per-write fsync):\n");
    for (size_t bs : {4096u, 65536u, 1048576u, 4194304u}) {
        std::string buf(bs, 'x');
        RawFile f;
        const std::string path = (root / "buf.tmp").string();
        if (!f.Open(path)) { std::printf("  open failed\n"); continue; }
        auto t0 = Clock::now();
        size_t written = 0;
        while (written < total) { f.Write(buf.data(), bs); written += bs; }
        f.Sync();
        double s = Secs(t0);
        f.Close();
        fs::remove(path);
        std::printf("  block=%7zu B : %8.1f MB/s  (%.3fs)\n", bs, total / s / 1e6, s);
    }

    // 2. 持久顺序写（每 1MiB fsync）——真实落盘顺序写上限。
    std::printf("\n[2] Durable sequential (fsync every 1 MiB):\n");
    for (size_t bs : {65536u, 1048576u}) {
        std::string buf(bs, 'y');
        RawFile f;
        const std::string path = (root / "durable.tmp").string();
        if (!f.Open(path)) continue;
        auto t0 = Clock::now();
        size_t written = 0, since_sync = 0;
        while (written < total) {
            f.Write(buf.data(), bs); written += bs; since_sync += bs;
            if (since_sync >= 1048576) { f.Sync(); since_sync = 0; }
        }
        f.Sync();
        double s = Secs(t0);
        f.Close();
        fs::remove(path);
        std::printf("  block=%7zu B : %8.1f MB/s  (%.3fs)\n", bs, total / s / 1e6, s);
    }

    // 3. fsync 延迟分布（4K 写 + fsync，采样 2000 次）。
    std::printf("\n[3] fsync latency (4K write + fsync, 2000 samples):\n");
    {
        std::string buf(4096, 'z');
        RawFile f;
        const std::string path = (root / "lat.tmp").string();
        if (f.Open(path)) {
            std::vector<uint64_t> lat;
            lat.reserve(2000);
            for (int i = 0; i < 2000; ++i) {
                f.Write(buf.data(), buf.size());
                auto t0 = Clock::now();
                f.Sync();
                lat.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        Clock::now() - t0).count()));
            }
            Latency("fsync-4K", std::move(lat));
            f.Close();
            fs::remove(path);
        }
    }

    // 4. 多线程并发持久写（各自文件，每 1MiB fsync）。
    std::printf("\n[4] Concurrent durable write (%d threads, fsync/1MiB each):\n", threads);
    {
        std::vector<double> per(threads, 0.0);
        std::vector<std::thread> ts;
        const size_t per_thread = total / threads;
        for (int t = 0; t < threads; ++t) {
            ts.emplace_back([&, t] {
                std::string buf(65536, 'w');
                RawFile f;
                const std::string path = (root / ("mt" + std::to_string(t) + ".tmp")).string();
                if (!f.Open(path)) return;
                auto t0 = Clock::now();
                size_t written = 0, since = 0;
                while (written < per_thread) {
                    f.Write(buf.data(), buf.size()); written += buf.size(); since += buf.size();
                    if (since >= 1048576) { f.Sync(); since = 0; }
                }
                f.Sync();
                per[t] = Secs(t0);
                f.Close();
                fs::remove(path);
            });
        }
        for (auto& th : ts) th.join();
        double max_s = *std::max_element(per.begin(), per.end());
        double sum_mb = 0;
        for (int t = 0; t < threads; ++t) sum_mb += per_thread / (per[t] > 0 ? per[t] : 1) / 1e6;
        std::printf("  aggregate=%8.1f MB/s  (wall=%.3fs, per-thread sum)\n", sum_mb, max_s);
    }

    fs::remove_all(root);
    std::printf("\nDone.\n");
    return 0;
}