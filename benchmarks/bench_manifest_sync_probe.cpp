// ============================================================================
// 文件: benchmarks/bench_manifest_sync_probe.cpp
// 模块: Windows MANIFEST Append+FlushFileBuffers 批处理代理基准
// A: n 条 100B 记录分别 Write+Flush；B: 合并为一次 Write+Flush。
// 每个样本独立文件，A/B 五轮交错，计时包含 Create/Write/Flush/Close/Delete。
// 检查短写与所有 I/O 错误；统计 nearest-rank p95/p99、median/MAD/CV。
// 这是文件系统代理，不直接代表 VersionSet::LogAndApply 的内部开销。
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
static bool WriteAll(HANDLE h, const char* data, size_t size) {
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
static bool Remove(const fs::path& p) {
    std::error_code ec; fs::remove(p, ec); return !ec;
}
static bool Measure(const fs::path& path, int records, bool batched, double* ms) {
    const auto begin = Clock::now();
    HANDLE h = ::CreateFileW(path.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS,
        FILE_ATTRIBUTE_NORMAL, nullptr);
    if (h == INVALID_HANDLE_VALUE) return false;
    bool ok = true;
    if (batched) {
        std::string all(static_cast<size_t>(records) * 100, 'B');
        ok = WriteAll(h, all.data(), all.size()) && ::FlushFileBuffers(h) != 0;
    } else {
        const std::string record(100, 'A');
        for (int i = 0; i < records; ++i) {
            if (!WriteAll(h, record.data(), record.size()) || !::FlushFileBuffers(h)) {
                ok = false; break;
            }
        }
    }
    if (!::CloseHandle(h)) ok = false;
    *ms = std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
    if (!Remove(path)) ok = false;
    return ok && *ms > 0.0;
}
static double Median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    const size_t n = v.size();
    return n % 2 ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2.0;
}
static double Mad(const std::vector<double>& v) {
    const double m = Median(v); std::vector<double> d;
    for (double x : v) d.push_back(std::abs(x - m));
    return Median(std::move(d));
}
static double CvPct(const std::vector<double>& v) {
    if (v.size() < 2) return 0.0;
    double mean = 0.0; for (double x : v) mean += x;
    mean /= static_cast<double>(v.size());
    double variance = 0.0; for (double x : v) variance += (x - mean) * (x - mean);
    return mean == 0.0 ? 0.0 :
        std::sqrt(variance / static_cast<double>(v.size())) / std::abs(mean) * 100.0;
}
static double NearestRank(const std::vector<double>& sorted, double p) {
    const size_t rank = std::max<size_t>(1,
        static_cast<size_t>(std::ceil(p * static_cast<double>(sorted.size()))));
    return sorted[std::min(sorted.size() - 1, rank - 1)];
}
static void Report(const char* label, const std::vector<double>& values) {
    std::vector<double> sorted = values; std::sort(sorted.begin(), sorted.end());
    std::printf("[%s] n=%zu median=%.3fms MAD=%.3fms CV=%.2f%% p95=%.3fms p99=%.3fms "
        "max=%.3fms percentile=nearest_rank\n", label, sorted.size(), Median(sorted),
        Mad(sorted), CvPct(sorted), NearestRank(sorted, 0.95), NearestRank(sorted, 0.99),
        sorted.back());
}
int main(int argc, char** argv) {
    const int rounds = argc > 1 ? std::atoi(argv[1]) : 20;
    if (rounds < 5 || rounds > 1000) {
        std::fprintf(stderr, "usage: %s [rounds:5..1000]\n", argv[0]); return 2;
    }
    fs::path root;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_manifest_sync_probe", &root, &ec)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n", ec.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup temp_cleanup(root);
    for (int n : {4, 8, 16}) {
        std::vector<double> a, b, paired;
        for (int r = 0; r < rounds; ++r) {
            double ams = 0.0, bms = 0.0;
            const fs::path ap = root / ("A-n" + std::to_string(n) + "-r" + std::to_string(r));
            const fs::path bp = root / ("B-n" + std::to_string(n) + "-r" + std::to_string(r));
            const bool ok = (r & 1) == 0
                ? (Measure(ap, n, false, &ams) && Measure(bp, n, true, &bms))
                : (Measure(bp, n, true, &bms) && Measure(ap, n, false, &ams));
            if (!ok) { std::fprintf(stderr, "n=%d round=%d I/O failed\n", n, r + 1); return 1; }
            a.push_back(ams); b.push_back(bms); paired.push_back(ams - bms);
        }
        std::printf("\n=== records=%d bytes=%d rounds=%d order=alternating ===\n", n, n * 100, rounds);
        Report("A append+sync each", a);
        Report("B batch append+sync", b);
        std::printf("[paired] median_saving_ms=%.3f MAD_saving_ms=%.3f\n",
            Median(paired), Mad(paired));
    }
    fs::remove_all(root, ec); return ec ? 1 : 0;
}
#else
#include <cstdio>
int main() { std::printf("Windows-only MANIFEST proxy probe; skipped on this platform\n"); return 0; }
#endif
