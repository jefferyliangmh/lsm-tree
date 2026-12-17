// ============================================================================
// 文件: benchmarks/bench_dual_sync.cpp
// 模块: A11 强同步代价探针（不注册 ctest）
//
// 测量三件事（同一进程、同一文件系统、同一记录大小）：
//   1. sync=true 的单键 Put：产品路径，WAL fsync + MANIFEST durable-boundary
//      Append+Sync。这是用户裁决保留的逐次 durable boundary，不能降级。
//   2. sync=false 且 sync_wal=false 的单键 Put：对照组，不要求本批 fsync。
//   3. 裸 pwrite+fsync：同等字节的文件系统单次持久化下限。它不是引擎的
//      WAL-only 模式——产品没有这条路径。用来给「双 Sync」提供外部参照。
//
// 用法: lsm_bench_dual_sync [n] [dir]
// 输出中位/P99/均值（毫秒）。数字只描述当前文件系统，不构成掉电证明。
// ============================================================================
#include "lsm/db.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <string>
#include <vector>

#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#endif

namespace fs = std::filesystem;

namespace {

double MsSince(std::chrono::steady_clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(
        std::chrono::steady_clock::now() - t0).count();
}

void Report(const char* name, std::vector<double> samples) {
    if (samples.empty()) {
        std::printf("%s n=0\n", name);
        return;
    }
    std::sort(samples.begin(), samples.end());
    double sum = 0;
    for (double v : samples) sum += v;
    const size_t n = samples.size();
    const double p50 = samples[n / 2];
    const double p99 = samples[std::min(n - 1, (n * 99) / 100)];
    std::printf("%s n=%zu p50=%.3fms p99=%.3fms mean=%.3fms\n",
        name, n, p50, p99, sum / static_cast<double>(n));
}

lsm::Options MakeOpt(const fs::path& dir, bool global_sync) {
    lsm::Options opt;
    opt.db_path = dir.generic_string();
    opt.sync_wal = global_sync;
    opt.write_buffer_bytes = 0;
    opt.memtable_bytes = 256 * 1024 * 1024;
    opt.memtable_entries = 10 * 1000 * 1000;
    opt.level0_trigger = 100000;
    opt.max_wal_bytes = 0;
    return opt;
}

std::vector<double> MeasurePuts(const fs::path& dir, bool per_batch_sync, int n) {
    fs::remove_all(dir);
    fs::create_directories(dir);
    lsm::DB db(MakeOpt(dir, false));
    lsm::WriteOptions wo;
    wo.sync = per_batch_sync;
    const std::string value(64, 'v');
    for (int i = 0; i < 16; ++i) {
        if (!db.Put("warm-" + std::to_string(i), value, wo).ok())
            std::fprintf(stderr, "warmup put failed\n");
    }
    std::vector<double> samples;
    samples.reserve(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        const auto t0 = std::chrono::steady_clock::now();
        auto st = db.Put("k" + std::to_string(i), value, wo);
        const double ms = MsSince(t0);
        if (!st.ok()) {
            std::fprintf(stderr, "put failed: %s\n", st.ToString().c_str());
            break;
        }
        samples.push_back(ms);
    }
    return samples;
}

#ifndef _WIN32
std::vector<double> MeasureRawFsync(const fs::path& path, int n) {
    fs::remove(path);
    const int fd = ::open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
    std::vector<double> samples;
    if (fd < 0) {
        std::perror("open raw fsync probe");
        return samples;
    }
    const std::string payload(128, 'w');
    samples.reserve(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        const auto t0 = std::chrono::steady_clock::now();
        if (::pwrite(fd, payload.data(), payload.size(),
                static_cast<off_t>(i) * 128) < 0 || ::fsync(fd) != 0) {
            std::perror("pwrite/fsync");
            break;
        }
        samples.push_back(MsSince(t0));
    }
    ::close(fd);
    return samples;
}
#endif

} // namespace

int main(int argc, char** argv) {
    const int n = argc > 1 ? std::atoi(argv[1]) : 100;
    const fs::path root = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path() / "lsm_dual_sync";
    if (n <= 0) {
        std::fprintf(stderr, "usage: %s [n] [dir]\n", argv[0]);
        return 2;
    }
    std::printf("dual-sync probe n=%d root=%s\n", n, root.generic_string().c_str());
    std::printf("note: sync=true is WAL fsync + MANIFEST durable boundary; "
                "raw fsync is a filesystem floor, not an engine WAL-only mode\n");
    Report("sync=true ", MeasurePuts(root / "synced", true, n));
    Report("sync=false", MeasurePuts(root / "async", false, n));
#ifndef _WIN32
    Report("raw-fsync", MeasureRawFsync(root / "raw.bin", n));
#else
    std::printf("raw-fsync skipped (Windows FlushFileBuffers probe is bench_manifest_sync_probe)\n");
#endif
    return 0;
}
