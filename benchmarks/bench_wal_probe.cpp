// ============================================================================
// 文件: benchmarks/bench_wal_probe.cpp
// 模块: WAL 并发 Append 微基准（sync=false）
//
// 仅测 WAL::Append，不包含 key 格式化、线程创建和 WAL Open；key 预构造，
// ready/start gate 对齐线程起跑。每条记录返回的 sequence 必须唯一且连续，
// 同时核验成功/失败总数。该探针不测持久化延迟（sync=false）。
// ============================================================================
#include "lsm/wal.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>
using Clock = std::chrono::steady_clock;
static bool ParseBoundedInt(const char* text, int minimum, int maximum, int* value) {
    if (!text || !*text || !value) return false;
    char* end = nullptr;
    const long parsed = std::strtol(text, &end, 10);
    if (end == text || *end != '\0' || parsed < minimum || parsed > maximum)
        return false;
    *value = static_cast<int>(parsed);
    return true;
}
int main(int argc, char** argv) {
    int thread_count = 16;
    int per_thread = 200000;
    if (argc > 3 ||
        (argc > 1 && !ParseBoundedInt(argv[1], 1, 256, &thread_count)) ||
        (argc > 2 && !ParseBoundedInt(argv[2], 1, 1000000, &per_thread))) {
        std::fprintf(stderr, "usage: %s [threads:1..256] [ops_per_thread:1..1000000]\n", argv[0]);
        return 2;
    }
    const uint64_t total = static_cast<uint64_t>(thread_count) *
        static_cast<uint64_t>(per_thread);
    if (total > 10000000) {
        std::fprintf(stderr, "total operations must be <= 10000000\n");
        return 2;
    }
    namespace fs = std::filesystem;
    const fs::path root = fs::temp_directory_path() / ("wal_probe-" +
        std::to_string(Clock::now().time_since_epoch().count()));
    std::error_code ec;
    // Exclusive creation avoids deleting or adopting an existing path if the
    // timestamp-based name collides with another process or stale user data.
    if (!fs::create_directory(root, ec) || ec) {
        std::fprintf(stderr, "cannot exclusively create WAL probe directory: %s\n",
            ec ? ec.message().c_str() : "path already exists");
        return 1;
    }
    bool ok = true;
    {
        lsm::WAL::Tuning tuning;
        tuning.cas_leader = true;
        tuning.direct_encode = true;
        tuning.write_buffer_bytes = 65536;
        lsm::WAL wal((root / "WAL-1.log").string(), false, 1, false, tuning);
        if (!wal.OpenStatus().ok()) {
            std::fprintf(stderr, "WAL open failed: %s\n", wal.OpenStatus().ToString().c_str());
            ok = false;
        } else {
            const std::string value(64, 'v');
            std::vector<std::vector<std::string>> keys(static_cast<size_t>(thread_count));
            for (int t = 0; t < thread_count; ++t) {
                auto& list = keys[static_cast<size_t>(t)];
                list.reserve(static_cast<size_t>(per_thread));
                for (int i = 0; i < per_thread; ++i)
                    list.push_back("wal-" + std::to_string(t) + "-" + std::to_string(i));
            }
            std::vector<uint64_t> sequences(static_cast<size_t>(total), 0);
            std::atomic<int> ready{0};
            std::atomic<bool> start{false};
            // 每个 worker 独占一个计数槽；Append 成功热路径不执行共享 atomic RMW。
            std::vector<uint64_t> thread_successes(static_cast<size_t>(thread_count), 0);
            std::vector<uint64_t> thread_errors(static_cast<size_t>(thread_count), 0);
            std::vector<std::thread> workers;
            workers.reserve(static_cast<size_t>(thread_count));
            for (int t = 0; t < thread_count; ++t) {
                workers.emplace_back([&, t] {
                    ready.fetch_add(1, std::memory_order_release);
                    while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                    const size_t base = static_cast<size_t>(t) * per_thread;
                    uint64_t local_successes = 0;
                    uint64_t local_errors = 0;
                    for (int i = 0; i < per_thread; ++i) {
                        uint64_t seq = 0;
                        const auto st = wal.Append(keys[static_cast<size_t>(t)][static_cast<size_t>(i)],
                            value, lsm::RecordType::kValue, &seq, false);
                        if (!st.ok()) {
                            ++local_errors;
                            break;
                        }
                        sequences[base + static_cast<size_t>(i)] = seq;
                        ++local_successes;
                    }
                    thread_successes[static_cast<size_t>(t)] = local_successes;
                    thread_errors[static_cast<size_t>(t)] = local_errors;
                });
            }
            while (ready.load(std::memory_order_acquire) != thread_count) std::this_thread::yield();
            const auto begin = Clock::now();
            start.store(true, std::memory_order_release);
            for (auto& worker : workers) worker.join();
            const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
            uint64_t successes = 0, errors = 0;
            for (int t = 0; t < thread_count; ++t) {
                successes += thread_successes[static_cast<size_t>(t)];
                errors += thread_errors[static_cast<size_t>(t)];
            }
            std::vector<uint8_t> seen(static_cast<size_t>(total) + 1, 0);
            uint64_t invalid = 0, duplicates_or_gaps = 0;
            for (uint64_t seq : sequences) {
                if (seq == 0 || seq > total) { ++invalid; continue; }
                if (++seen[static_cast<size_t>(seq)] != 1) ++duplicates_or_gaps;
            }
            for (uint64_t seq = 1; seq <= total; ++seq)
                if (seen[static_cast<size_t>(seq)] != 1) ++duplicates_or_gaps;
            const bool duration_valid = seconds > 0.0 && std::isfinite(seconds);
            ok = duration_valid && errors == 0 && successes == total &&
                invalid == 0 && duplicates_or_gaps == 0;
            const std::string append_rate = duration_valid
                ? std::to_string(static_cast<double>(successes) / seconds) : "unavailable";
            std::printf("[wal-probe] threads=%d ops_per_thread=%d expected=%llu "
                "success=%llu errors=%llu seconds=%.3f append_ops/s=%s "
                "sequence_invalid=%llu duplicates_or_gaps=%llu result=%s\n",
                thread_count, per_thread, static_cast<unsigned long long>(total),
                static_cast<unsigned long long>(successes),
                static_cast<unsigned long long>(errors), seconds, append_rate.c_str(),
                static_cast<unsigned long long>(invalid),
                static_cast<unsigned long long>(duplicates_or_gaps), ok ? "PASS" : "FAIL");
        }
    } // WAL is closed before its directory is removed.
    fs::remove_all(root, ec);
    return ok && !ec ? 0 : 1;
}
