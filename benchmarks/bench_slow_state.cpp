// ============================================================================
// 文件: benchmarks/bench_slow_state.cpp
// 模块: 慢态根因探测基准（设备双态 vs 软件缺陷）
// 职责: 绕开引擎，连续大容量持久写观察 SSD 缓存耗尽/吞吐衰减曲线——
//   每写满 chunk_mib（默认 64MiB）做一次 FlushFileBuffers，记录该窗口
//   的吞吐与本次 Sync 耗时。消费级 SSD 的 SLC 缓存耗尽/垃圾回收会让
//   持续写吞吐从数百 MB/s 跌到几十 MB/s（"慢态"）；若曲线出现明显
//   台阶/抖动且与库基准的快慢双态对应，则慢态属设备特性而非软件缺陷。
// 输出: 逐窗口 [序号 累计MiB 窗口MB/s Sync_ms]，末尾给前后半程均值对比。
// 用法: lsm_bench_slow_state [总MiB=2048] [窗口MiB=64] [块KiB=1024]
// 口径: 系统临时目录（与库基准同盘），结束即删。平台 API 仅在本基准。
// ============================================================================
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

using Clock = std::chrono::steady_clock;
static double Ms(Clock::time_point t) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t).count();
}

int main(int argc, char** argv) {
    const size_t total_mib = argc > 1 ? std::strtoul(argv[1], nullptr, 10) : 2048;
    const size_t chunk_mib = argc > 2 ? std::strtoul(argv[2], nullptr, 10) : 64;
    const size_t block_kib = argc > 3 ? std::strtoul(argv[3], nullptr, 10) : 1024;
    if (total_mib == 0 || chunk_mib == 0 || block_kib == 0) return 2;
    namespace fs = std::filesystem;
    const fs::path root = fs::temp_directory_path() / "lsm_slow_state";
    std::error_code ec;
    fs::remove_all(root, ec);
    fs::create_directories(root, ec);
    const std::string path = (root / "sustained.bin").string();

#ifdef _WIN32
    HANDLE h = ::CreateFileA(path.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS,
        FILE_ATTRIBUTE_NORMAL | FILE_FLAG_SEQUENTIAL_SCAN, nullptr);
    if (h == INVALID_HANDLE_VALUE) return 1;
#else
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return 1;
#endif
    const std::string block(block_kib * 1024, 's');
    const size_t blocks_per_chunk = chunk_mib * 1024 / block_kib;
    const size_t n_chunks = total_mib / chunk_mib;
    std::vector<double> win_mbps, sync_ms;
    std::printf("=== slow-state probe: total=%zuMiB chunk=%zuMiB block=%zuKiB (persist every chunk) ===\n",
        total_mib, chunk_mib, block_kib);
    for (size_t c = 0; c < n_chunks; ++c) {
        const auto t0 = Clock::now();
        for (size_t b = 0; b < blocks_per_chunk; ++b) {
#ifdef _WIN32
            DWORD done = 0;
            if (!::WriteFile(h, block.data(), static_cast<DWORD>(block.size()), &done, nullptr)
                || done != block.size()) return 1;
#else
            if (::write(fd, block.data(), block.size()) != static_cast<ssize_t>(block.size())) return 1;
#endif
        }
        const double write_ms = Ms(t0);
        const auto t1 = Clock::now();
#ifdef _WIN32
        if (!::FlushFileBuffers(h)) return 1;
#else
        if (::fdatasync(fd) != 0) return 1;
#endif
        const double s_ms = Ms(t1);
        const double mbps = chunk_mib / ((write_ms + s_ms) / 1000.0);
        win_mbps.push_back(mbps);
        sync_ms.push_back(s_ms);
        std::printf("  [%3zu] cum=%5zuMiB win=%7.1fMB/s sync=%8.2fms\n",
            c, (c + 1) * chunk_mib, mbps, s_ms);
        std::fflush(stdout);
    }
#ifdef _WIN32
    ::CloseHandle(h);
#else
    ::close(fd);
#endif
    // 前后半程对比：衰减比 <0.7 提示缓存耗尽/设备慢态。
    const size_t half = win_mbps.size() / 2;
    double first = 0, second = 0, smax = 0;
    for (size_t i = 0; i < half; ++i) first += win_mbps[i];
    for (size_t i = half; i < win_mbps.size(); ++i) second += win_mbps[i];
    for (double s : sync_ms) smax = std::max(smax, s);
    first /= half > 0 ? half : 1;
    second /= (win_mbps.size() - half) > 0 ? (win_mbps.size() - half) : 1;
    std::printf("[summary] first_half=%.1fMB/s second_half=%.1fMB/s ratio=%.2f max_sync=%.1fms\n",
        first, second, second / (first > 0 ? first : 1), smax);
    std::printf("[verdict] %s\n", second < first * 0.7
        ? "SUSTAINED-WRITE DECAY: device cache exhaustion / GC likely (hardware slow state)"
        : "no major decay in this window");
    fs::remove_all(root, ec);
    return 0;
}