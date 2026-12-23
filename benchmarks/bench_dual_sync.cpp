// ============================================================================
// 文件: benchmarks/bench_dual_sync.cpp
// 模块: WriteOptions.sync 单键 Put 与裸文件 pwrite+fsync 对照
//
// 三种路径：
// 1. WriteOptions.sync=true：每次 Put 请求同步 durable boundary。
// 2. WriteOptions.sync=false：不要求该 Put 执行 WAL fsync。
// 3. 裸 pwrite+fsync：每次写入与对应 WAL record 估算长度相同的字节，
//    仅作为文件系统控制组，不等同 LSM WAL/MANIFEST 持久化路径。
//
// 五轮交错 A/B 顺序；每轮新 DB；key/value 预构造；计时只覆盖 Put 调用。
// sync=true/false 的 WAL sync 调用增量必须分别等于 n/0，否则测量失败。
// ============================================================================
#include "lsm/db.h"
#include "bench_temp_dir.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#endif

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

struct RootGuard {
    fs::path path;
    ~RootGuard() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
};

static double MsSince(Clock::time_point start) {
    return std::chrono::duration<double, std::milli>(Clock::now() - start).count();
}
static double Median(std::vector<double> values) {
    if (values.empty()) return 0.0;
    std::sort(values.begin(), values.end());
    const size_t n = values.size();
    return n % 2 ? values[n / 2] : (values[n / 2 - 1] + values[n / 2]) / 2.0;
}
static double Mad(const std::vector<double>& values) {
    if (values.empty()) return 0.0;
    const double center = Median(values);
    std::vector<double> deviations;
    deviations.reserve(values.size());
    for (double value : values)
        deviations.push_back(std::abs(value - center));
    return Median(std::move(deviations));
}
static double CvPct(const std::vector<double>& values) {
    if (values.size() < 2) return 0.0;
    double mean = 0.0;
    for (double value : values) mean += value;
    mean /= static_cast<double>(values.size());
    if (mean == 0.0) return 0.0;
    double variance = 0.0;
    for (double value : values) {
        const double d = value - mean;
        variance += d * d;
    }
    return std::sqrt(variance / static_cast<double>(values.size())) /
        std::abs(mean) * 100.0;
}
static double NearestRank(const std::vector<double>& values, double p) {
    if (values.empty()) return 0.0;
    const size_t rank = std::max<size_t>(1,
        static_cast<size_t>(std::ceil(p * static_cast<double>(values.size()))));
    return values[std::min(values.size() - 1, rank - 1)];
}
static bool Report(const char* name, const std::vector<double>& samples,
    size_t expected) {
    if (samples.size() != expected || samples.empty()) {
        std::printf("%s status=invalid samples=%zu expected=%zu\n",
            name, samples.size(), expected);
        return false;
    }
    const double mean = [&samples] {
        double sum = 0.0;
        for (double x : samples) sum += x;
        return sum / static_cast<double>(samples.size());
    }();
    std::vector<double> sorted = samples;
    std::sort(sorted.begin(), sorted.end());
    std::printf("%s n=%zu method=nearest_rank p50=%.3fms p99=%.3fms "
        "mean=%.3fms MAD=%.3fms CV=%.2f%% min=%.3fms max=%.3fms\n",
        name, sorted.size(), NearestRank(sorted, 0.50),
        NearestRank(sorted, 0.99), mean, Mad(samples), CvPct(samples),
        sorted.front(), sorted.back());
    return true;
}

static lsm::Options MakeOpt(const fs::path& dir) {
    lsm::Options opt;
    opt.db_path = dir.generic_string();
    // 每个请求的同步由 WriteOptions.sync 控制；关闭全局/周期性同步。
    opt.sync_wal = false;
    // 开启 WAL 统计，仅用于验证 WriteOptions.sync 的实际 sync 调用数；
    // 两个 Put 模式使用同一统计配置，避免把“未采集”误判为“没有 fsync”。
    opt.collect_write_path_stats = true;
    opt.wal_sync_interval_us = 0;
    opt.wal_bytes_per_sync = 0;
    opt.bg_interval_ms = 3600000;
    opt.write_buffer_bytes = 0;
    opt.memtable_bytes = 256 * 1024 * 1024;
    opt.memtable_entries = 10 * 1000 * 1000;
    opt.level0_trigger = 100000;
    opt.max_wal_bytes = 0;
    return opt;
}

static std::vector<double> MeasurePuts(const fs::path& dir,
    bool per_put_sync, int n) {
    std::error_code ec;
    fs::remove_all(dir, ec);
    if (ec) return {};
    fs::create_directories(dir, ec);
    if (ec) return {};

    lsm::DB db(MakeOpt(dir));
    lsm::WriteOptions write_options;
    write_options.sync = per_put_sync;
    const std::string value(64, 'v');
    for (int i = 0; i < 16; ++i) {
        if (!db.Put("warm-" + std::to_string(i), value, write_options).ok()) {
            std::fprintf(stderr, "warmup Put failed\n");
            return {};
        }
    }

    std::vector<std::string> keys;
    keys.reserve(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i)
        keys.push_back("k" + std::to_string(i));

    const auto stats_before = db.GetStats(true);
    std::vector<double> samples;
    samples.reserve(static_cast<size_t>(n));
    for (const auto& key : keys) {
        const auto t0 = Clock::now();
        const auto status = db.Put(key, value, write_options);
        const double elapsed = MsSince(t0);
        if (!status.ok() || elapsed <= 0.0) {
            std::fprintf(stderr, "Put failed: %s\n", status.ToString().c_str());
            return {};
        }
        samples.push_back(elapsed);
    }

    const auto stats_after = db.GetStats(true);
    if (stats_after.puts < stats_before.puts ||
        stats_after.puts - stats_before.puts != static_cast<uint64_t>(n)) {
        std::fprintf(stderr, "Put accounting mismatch: expected=%d\n", n);
        return {};
    }
    if (stats_after.write_path.wal_sync_calls <
        stats_before.write_path.wal_sync_calls) {
        std::fprintf(stderr, "WAL sync counter regressed\n");
        return {};
    }
    const uint64_t sync_delta = stats_after.write_path.wal_sync_calls -
        stats_before.write_path.wal_sync_calls;
    const uint64_t expected_syncs = per_put_sync ? static_cast<uint64_t>(n) : 0;
    if (sync_delta != expected_syncs) {
        std::fprintf(stderr, "WAL sync accounting mismatch: per_put_sync=%d "
            "actual=%llu expected=%llu\n", per_put_sync ? 1 : 0,
            static_cast<unsigned long long>(sync_delta),
            static_cast<unsigned long long>(expected_syncs));
        return {};
    }
    return samples; // DB close/destructor is outside per-Put samples.
}

#ifndef _WIN32
static std::vector<double> MeasureRawFsync(const fs::path& path, int n) {
    std::error_code ec;
    fs::remove(path, ec);
    if (ec) return {};
    const int fd = ::open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
    if (fd < 0) {
        std::perror("open raw fsync probe");
        return {};
    }

    std::vector<double> samples;
    samples.reserve(static_cast<size_t>(n));
    off_t file_offset = 0;
    for (int i = 0; i < n; ++i) {
        const std::string key = "k" + std::to_string(i);
        // 与 WAL v2 record framing + key + value 的估算长度一致。
        const size_t payload_size = 27 + key.size() + 64;
        const std::string payload(payload_size, 'r');
        const auto t0 = Clock::now();
        size_t written_total = 0;
        while (written_total < payload.size()) {
            const ssize_t written = ::pwrite(fd, payload.data() + written_total,
                payload.size() - written_total,
                file_offset + static_cast<off_t>(written_total));
            if (written < 0 && errno == EINTR) continue;
            if (written <= 0) {
                std::perror("pwrite");
                (void)::close(fd);
                return {};
            }
            written_total += static_cast<size_t>(written);
        }
        if (::fsync(fd) != 0) {
            std::perror("fsync");
            (void)::close(fd);
            return {};
        }
        const double elapsed = MsSince(t0);
        if (!(elapsed > 0.0) || !std::isfinite(elapsed)) {
            std::fprintf(stderr, "raw fsync sample duration unavailable at op=%d\n", i);
            (void)::close(fd);
            return {};
        }
        samples.push_back(elapsed);
        file_offset += static_cast<off_t>(payload.size());
    }
    if (::close(fd) != 0) {
        std::perror("close raw fsync file");
        return {};
    }
    const auto actual_size = fs::file_size(path, ec);
    if (ec || actual_size != static_cast<uintmax_t>(file_offset) ||
        samples.size() != static_cast<size_t>(n))
        return {};
    return samples;
}
#endif

int main(int argc, char** argv) {
    const int n = argc > 1 ? std::atoi(argv[1]) : 100;
    const fs::path root = argc > 2 ? fs::path(argv[2]) :
        fs::temp_directory_path() / "lsm_dual_sync";
    constexpr int kRounds = 5;
    if (n < 10 || n > 20000) {
        std::fprintf(stderr, "usage: %s [n:10..20000] [dir]\n", argv[0]);
        return 2;
    }
    std::error_code ec;
    fs::create_directories(root, ec);
    if (ec) return 2;
    fs::path run_root;
    if (!bench::CreateUniqueDirectory(root, "run", &run_root, &ec)) {
        std::fprintf(stderr, "cannot exclusively create dual-sync run directory: %s\n", ec.message().c_str());
        return 2;
    }
    RootGuard cleanup{run_root};

    std::vector<double> sync_samples, async_samples, raw_samples;
    std::vector<double> paired_median_delta_ms;
    sync_samples.reserve(static_cast<size_t>(n) * kRounds);
    async_samples.reserve(static_cast<size_t>(n) * kRounds);
    raw_samples.reserve(static_cast<size_t>(n) * kRounds);
    paired_median_delta_ms.reserve(kRounds);
    std::printf("dual-sync probe n=%d rounds=%d root=%s key_value_prebuilt=1 "
        "sync_policy=WriteOptions.sync per_put_sync_count_checked=1 metrics_enabled=1 "
        "order=alternating\n", n, kRounds, run_root.generic_string().c_str());
    std::printf("note: raw pwrite+fsync matches estimated WAL record length only; "
        "it is a filesystem control, not an LSM WAL/MANIFEST path\n");

    for (int round = 0; round < kRounds; ++round) {
        std::vector<double> sync_round, async_round;
        const fs::path sync_path = run_root / ("sync-r" + std::to_string(round));
        const fs::path async_path = run_root / ("async-r" + std::to_string(round));
        if ((round & 1) == 0) {
            sync_round = MeasurePuts(sync_path, true, n);
            async_round = MeasurePuts(async_path, false, n);
        } else {
            async_round = MeasurePuts(async_path, false, n);
            sync_round = MeasurePuts(sync_path, true, n);
        }
        if (sync_round.size() != static_cast<size_t>(n) ||
            async_round.size() != static_cast<size_t>(n)) {
            std::fprintf(stderr, "round %d incomplete sync=%zu async=%zu expected=%d\n",
                round + 1, sync_round.size(), async_round.size(), n);
            return 1;
        }
        paired_median_delta_ms.push_back(Median(sync_round) - Median(async_round));
        sync_samples.insert(sync_samples.end(), sync_round.begin(), sync_round.end());
        async_samples.insert(async_samples.end(), async_round.begin(), async_round.end());
#ifndef _WIN32
        auto raw_round = MeasureRawFsync(run_root / ("raw-r" + std::to_string(round) + ".bin"), n);
        if (raw_round.size() != static_cast<size_t>(n)) {
            std::fprintf(stderr, "raw fsync round %d incomplete\n", round + 1);
            return 1;
        }
        raw_samples.insert(raw_samples.end(), raw_round.begin(), raw_round.end());
        std::printf("[paired-round] round=%d sync_true_median_ms=%.3f "
            "sync_false_median_ms=%.3f raw_fsync_median_ms=%.3f delta_ms=%.3f\n",
            round + 1, Median(sync_round), Median(async_round), Median(raw_round),
            paired_median_delta_ms.back());
#else
        std::printf("[paired-round] round=%d sync_true_median_ms=%.3f "
            "sync_false_median_ms=%.3f delta_ms=%.3f\n",
            round + 1, Median(sync_round), Median(async_round),
            paired_median_delta_ms.back());
#endif
    }

    const size_t expected = static_cast<size_t>(n) * kRounds;
    bool ok = Report("WriteOptions.sync=true ", sync_samples, expected);
    ok = Report("WriteOptions.sync=false", async_samples, expected) && ok;
#ifndef _WIN32
    ok = Report("raw-pwrite-fsync", raw_samples, expected) && ok;
#else
    std::printf("raw-pwrite-fsync skipped on Windows; use bench_manifest_sync_probe\n");
#endif
    std::printf("[paired-summary] rounds=%d median_delta_ms=%.3f MAD_delta_ms=%.3f CV_delta=%.2f%%\n",
        kRounds, Median(paired_median_delta_ms), Mad(paired_median_delta_ms),
        CvPct(paired_median_delta_ms));
    return ok ? 0 : 1;
}
