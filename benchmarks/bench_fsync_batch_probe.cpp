// ============================================================================
// 文件: benchmarks/bench_fsync_batch_probe.cpp
// 模块: Windows 多文件 FlushFileBuffers 批处理代理基准
// A: 每个文件 Write+FlushFileBuffers；B: 全部 Write 后集中 FlushFileBuffers。
// 5 轮交错执行 A/B；计时包含 Create/Write/Flush/Close/Delete；所有 I/O 错误
// 和短写均使样本失败。该探针是文件系统代理，不等同于引擎 compaction 实现。
// ============================================================================
#ifdef _WIN32
#include <windows.h>
#include "bench_temp_dir.h"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <string>
#include <utility>
#include <vector>
using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
static bool WriteAll(HANDLE h, const std::vector<char>& data) {
    size_t offset = 0;
    while (offset < data.size()) {
        const DWORD request = static_cast<DWORD>(std::min<size_t>(
            data.size() - offset, (std::numeric_limits<DWORD>::max)()));
        DWORD written = 0;
        if (!::WriteFile(h, data.data() + offset, request, &written, nullptr) || written == 0)
            return false;
        offset += written;
    }
    return true;
}
static bool Remove(const fs::path& p) {
    std::error_code ec;
    fs::remove(p, ec);
    return !ec;
}
static bool MeasureA(const fs::path& dir, int files, const std::vector<char>& payload,
    double* ms) {
    std::error_code ec;
    fs::create_directories(dir, ec);
    if (ec) return false;
    const auto begin = Clock::now();
    bool ok = true;
    for (int i = 0; i < files; ++i) {
        const fs::path p = dir / (L"file-" + std::to_wstring(i) + L".dat");
        HANDLE h = ::CreateFileW(p.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS,
            FILE_ATTRIBUTE_NORMAL, nullptr);
        if (h == INVALID_HANDLE_VALUE) { ok = false; break; }
        const bool wrote = WriteAll(h, payload);
        const bool synced = wrote && ::FlushFileBuffers(h) != 0;
        const bool closed = ::CloseHandle(h) != 0;
        if (!wrote || !synced || !closed) ok = false;
        if (!Remove(p)) ok = false;
        if (!ok) break;
    }
    *ms = std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
    return ok && *ms > 0.0;
}
static bool MeasureB(const fs::path& dir, int files, const std::vector<char>& payload,
    double* ms) {
    std::error_code ec;
    fs::create_directories(dir, ec);
    if (ec) return false;
    std::vector<HANDLE> handles(static_cast<size_t>(files), INVALID_HANDLE_VALUE);
    std::vector<fs::path> paths;
    paths.reserve(static_cast<size_t>(files));
    const auto begin = Clock::now();
    bool ok = true;
    for (int i = 0; i < files; ++i) {
        paths.push_back(dir / (L"file-" + std::to_wstring(i) + L".dat"));
        HANDLE h = ::CreateFileW(paths.back().c_str(), GENERIC_WRITE, 0, nullptr,
            CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        handles[static_cast<size_t>(i)] = h;
        if (h == INVALID_HANDLE_VALUE || !WriteAll(h, payload)) { ok = false; break; }
    }
    if (ok) for (HANDLE h : handles) {
        if (h == INVALID_HANDLE_VALUE || !::FlushFileBuffers(h)) { ok = false; break; }
    }
    for (HANDLE& h : handles) {
        if (h != INVALID_HANDLE_VALUE) {
            if (!::CloseHandle(h)) ok = false;
            h = INVALID_HANDLE_VALUE;
        }
    }
    for (const auto& p : paths) if (!Remove(p)) ok = false;
    *ms = std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
    return ok && *ms > 0.0;
}
static double Median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    const size_t n = v.size();
    return n % 2 ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2.0;
}
static double Mad(const std::vector<double>& v) {
    const double m = Median(v);
    std::vector<double> d;
    for (double x : v) d.push_back(std::abs(x - m));
    return Median(std::move(d));
}
static double CvPct(const std::vector<double>& v) {
    if (v.size() < 2) return 0.0;
    double mean = 0.0;
    for (double x : v) mean += x;
    mean /= static_cast<double>(v.size());
    double variance = 0.0;
    for (double x : v) variance += (x - mean) * (x - mean);
    return mean == 0.0 ? 0.0 :
        std::sqrt(variance / static_cast<double>(v.size())) / std::abs(mean) * 100.0;
}
int main(int argc, char** argv) {
    const int files = argc > 1 ? std::atoi(argv[1]) : 16;
    const int mib = argc > 2 ? std::atoi(argv[2]) : 8;
    if (files < 1 || files > 64 || mib < 1 || mib > 256) {
        std::fprintf(stderr, "usage: %s [files:1..64] [MiB_per_file:1..256]\n", argv[0]);
        return 2;
    }
    const std::vector<char> payload(static_cast<size_t>(mib) * 1024 * 1024, 'x');
    fs::path root;
    std::error_code root_error;
    if (!bench::CreateUniqueTempDirectory("lsm_fsync_batch_probe", &root, &root_error)) {
        std::fprintf(stderr, "cannot create exclusive fsync probe directory: %s\n",
            root_error.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup root_cleanup(root);
    std::vector<double> a, b, paired;
    for (int r = 0; r < 5; ++r) {
        double ams = 0.0, bms = 0.0;
        const fs::path ad = root / ("A-" + std::to_string(r));
        const fs::path bd = root / ("B-" + std::to_string(r));
        const bool ok = (r & 1) == 0
            ? (MeasureA(ad, files, payload, &ams) && MeasureB(bd, files, payload, &bms))
            : (MeasureB(bd, files, payload, &bms) && MeasureA(ad, files, payload, &ams));
        if (!ok) { std::fprintf(stderr, "round %d invalid I/O\n", r + 1); return 1; }
        a.push_back(ams); b.push_back(bms); paired.push_back(ams - bms);
        std::printf("[round] %d A=%.2fms B=%.2fms saving=%.2fms\n", r + 1, ams, bms, ams - bms);
    }
    std::printf("[summary] files=%d total_MiB=%.1f rounds=5 "
        "A_median=%.2f MAD=%.2f CV=%.2f%% B_median=%.2f MAD=%.2f CV=%.2f%% "
        "paired_saving_median=%.2fms MAD=%.2fms\n",
        files, static_cast<double>(files) * mib, Median(a), Mad(a), CvPct(a),
        Median(b), Mad(b), CvPct(b), Median(paired), Mad(paired));
    std::error_code ec; fs::remove_all(root, ec);
    return ec ? 1 : 0;
}
#else
#include <cstdio>
int main() { std::printf("Windows-only file-system proxy probe; skipped on this platform\n"); return 0; }
#endif
