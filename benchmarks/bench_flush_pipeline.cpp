// ============================================================================
// 文件: benchmarks/bench_flush_pipeline.cpp
// 模块: WAL 落盘流水线 PoC（lsm_bench_flush_pipeline）
// 职责: 验证「写者无锁入队 + 后台单消费者攒 64KB 批量刷盘」能否逼近
//   磁盘顺序写上限（bench_disk_raw 实测 88~150 MB/s）。
//
// 测量:
//   1. 写者 Push 吞吐（纯内存 append，不等待落盘）—— 前台速度上限。
//   2. 后台单消费者刷盘带宽（攒满 64KB 一次 WriteFile + fsync）。
//   3. 两者对比：若刷盘带宽 ≈ bench_disk_raw 的持久写，说明「单消费者
//      64KB 批量刷盘」能充分利用磁盘，且与写者完全解耦（无抢锁）。
//
// 用法: lsm_bench_flush_pipeline [线程=8] [总记录=4000000] [段字节=65536]
// ============================================================================
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include "lsm/mpsc_queue.h"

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
    void Close() { if (h != INVALID_HANDLE_VALUE) ::CloseHandle(h); }
#else
    int fd = -1;
    bool Open(const std::string& p) { fd = ::open(p.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644); return fd >= 0; }
    bool Write(const char* d, size_t n) { return ::write(fd, d, n) == static_cast<ssize_t>(n); }
    bool Sync() { return ::fdatasync(fd) == 0; }
    void Close() { if (fd >= 0) ::close(fd); }
#endif
};

struct Rec { char data[25]; };

int main(int argc, char** argv) {
    const int threads = argc > 1 ? std::atoi(argv[1]) : 8;
    const uint64_t total = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 4000000;
    const size_t seg = argc > 3 ? std::strtoul(argv[3], nullptr, 10) : 65536;

    namespace fs = std::filesystem;
    const fs::path path = fs::temp_directory_path() / "lsm_flush_pipeline.wal";
    fs::remove(path);

    std::printf("=== WAL flush pipeline PoC (threads=%d total=%llu seg=%zu) ===\n",
        threads, (unsigned long long)total, seg);

    using Q = lsm::MpscQueue<Rec>;
    Q q;

    std::atomic<uint64_t> flushed_bytes{ 0 };
    std::atomic<bool> stop{ false };
    std::thread flusher([&] {
        RawFile f;
        if (!f.Open(path.string())) { std::printf("open failed\n"); return; }
        std::vector<char> buf;
        buf.reserve(seg + 65536);
        auto flush = [&](bool force) {
            if (buf.size() >= seg || (force && !buf.empty())) {
                f.Write(buf.data(), buf.size());
                f.Sync();
                flushed_bytes.fetch_add(buf.size(), std::memory_order_relaxed);
                buf.clear();
            }
        };
        while (!stop.load(std::memory_order_acquire)) {
            auto [first, last] = q.DrainAll();
            if (first == nullptr) { flush(true); std::this_thread::yield(); continue; }
            for (auto* n = first; ; ) {
                buf.insert(buf.end(), n->value.data, n->value.data + sizeof(Rec));
                auto* next = n->next.load(std::memory_order_acquire);
                if (n == last) break;
                delete n;
                n = next;
            }
            flush(false);
        }
        flush(true);
        f.Close();
    });

    std::vector<std::thread> ws;
    std::atomic<bool> start{ false };
    const uint64_t per = total / threads;
    for (int t = 0; t < threads; ++t) {
        ws.emplace_back([&] {
            while (!start.load(std::memory_order_acquire)) {}
            for (uint64_t i = 0; i < per; ++i) {
                auto* node = new Q::Node();
                std::memset(node->value.data, 'x', sizeof(Rec));
                q.Push(node);
            }
        });
    }

    auto t0 = Clock::now();
    start.store(true, std::memory_order_release);
    for (auto& w : ws) w.join();
    double wall = Secs(t0);
    const uint64_t pushed = static_cast<uint64_t>(per) * threads;

    // 等后台刷完。
    auto t1 = Clock::now();
    while (flushed_bytes.load(std::memory_order_acquire) < pushed * sizeof(Rec)) {
        if (Secs(t1) > 30.0) break;
        std::this_thread::yield();
    }
    double flush_wall = Secs(t0);
    stop.store(true, std::memory_order_release);
    flusher.join();

    std::printf("  writers: %llu ops in %.3fs => %.0f ops/s\n",
        (unsigned long long)pushed, wall, pushed / wall);
    std::printf("  flush:   %llu bytes in %.3fs => %.1f MB/s (%.0f ops/s)\n",
        (unsigned long long)flushed_bytes.load(), flush_wall,
        flushed_bytes.load() / flush_wall / 1e6,
        flushed_bytes.load() / sizeof(Rec) / flush_wall);

    fs::remove(path);
    return 0;
}
