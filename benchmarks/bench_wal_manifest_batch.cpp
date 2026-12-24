// ============================================================================
// File: benchmarks/bench_wal_manifest_batch.cpp
// Purpose: strict WAL end-to-end A/B for MANIFEST ready-prefix batch limits.
//
// Every run keeps the durability contract fixed:
//   sync_wal=true, wal_sync_interval_us=0, wal_bytes_per_sync=0.
// Only wal_manifest_max_batch_descriptors changes between A/B samples.
// Writers use disjoint prebuilt keys and independent WriteBatch instances.
// The timed window covers successful DB::Write calls only. After timing, the
// benchmark checks all write-path counters and reopens the DB to verify every
// acknowledged value. It is not a comparison against asynchronous/budgeted WAL.
// ============================================================================
#include "bench_temp_dir.h"
#include "lsm/db.h"
#include "lsm/options.h"
#include "lsm/write_batch.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

namespace {

struct Percentiles {
    uint64_t p50_ns = 0;
    uint64_t p95_ns = 0;
    uint64_t p99_ns = 0;
    uint64_t max_ns = 0;
};

uint64_t NearestRank(const std::vector<uint64_t>& sorted, double p) {
    if (sorted.empty()) return 0;
    const size_t rank = std::max<size_t>(1, static_cast<size_t>(
        std::ceil(p * static_cast<double>(sorted.size()))));
    return sorted[std::min(sorted.size() - 1, rank - 1)];
}

Percentiles Summarize(std::vector<uint64_t> samples) {
    Percentiles result;
    if (samples.empty()) return result;
    std::sort(samples.begin(), samples.end());
    result.p50_ns = NearestRank(samples, 0.50);
    result.p95_ns = NearestRank(samples, 0.95);
    result.p99_ns = NearestRank(samples, 0.99);
    result.max_ns = samples.back();
    return result;
}

bool ParseUnsigned(const char* text, uint64_t minimum, uint64_t maximum,
    uint64_t* value) {
    if (!text || !value || *text == '\0') return false;
    char* end = nullptr;
    const unsigned long long parsed = std::strtoull(text, &end, 10);
    if (end == text || *end != '\0' || parsed < minimum || parsed > maximum)
        return false;
    *value = static_cast<uint64_t>(parsed);
    return true;
}

lsm::Options MakeOptions(const fs::path& dir, int cas, size_t manifest_batch_limit,
    uint32_t manifest_batch_wait_us, uint64_t total) {
    lsm::Options opt;
    opt.db_path = dir.generic_string();
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;
    opt.wal_bytes_per_sync = 0;
    opt.wal_cas = cas != 0;
    opt.wal_group_commit_us = 0;
    opt.wal_cas_batch_us = 0;
    opt.wal_cas_batch_adaptive = false;
    opt.wal_manifest_max_batch_descriptors = manifest_batch_limit;
    opt.wal_manifest_batch_wait_us = manifest_batch_wait_us;
    opt.collect_write_path_stats = false;
    opt.bg_interval_ms = 3600000;
    opt.write_buffer_bytes = 0;
    opt.memtable_bytes = 16ull * 1024 * 1024 * 1024;
    opt.memtable_entries = static_cast<size_t>(total + 1);
    opt.level0_trigger = 100000;
    opt.max_wal_bytes = 0;
    return opt;
}

uint64_t ExpectedWriteBatches(uint64_t total, int threads, int batch_size) {
    const uint64_t base = total / static_cast<uint64_t>(threads);
    const uint64_t remainder = total % static_cast<uint64_t>(threads);
    uint64_t result = 0;
    for (int t = 0; t < threads; ++t) {
        const uint64_t count = base + (static_cast<uint64_t>(t) < remainder ? 1u : 0u);
        result += (count + static_cast<uint64_t>(batch_size) - 1) /
            static_cast<uint64_t>(batch_size);
    }
    return result;
}

} // namespace

int main(int argc, char** argv) {
    uint64_t parsed_threads = 8;
    uint64_t parsed_batch_size = 16;
    uint64_t total = 20000;
    uint64_t parsed_cas = 1;
    uint64_t manifest_limit = 1;
    uint64_t manifest_wait_us = 0;
    if ((argc > 1 && !ParseUnsigned(argv[1], 1, 256, &parsed_threads)) ||
        (argc > 2 && !ParseUnsigned(argv[2], 1, 1000000, &parsed_batch_size)) ||
        (argc > 3 && !ParseUnsigned(argv[3], 100, 2000000, &total)) ||
        (argc > 4 && !ParseUnsigned(argv[4], 0, 1, &parsed_cas)) ||
        (argc > 5 && !ParseUnsigned(argv[5], 1, 256, &manifest_limit)) ||
        (argc > 6 && !ParseUnsigned(argv[6], 0, 5000, &manifest_wait_us)) || argc > 7) {
        std::fprintf(stderr,
            "usage: %s [threads:1..256=8] [batch_size:1..1000000=16] "
            "[total:100..2000000=20000] [cas:0|1=1] "
            "[manifest_batch_limit:1..256=1] [manifest_batch_wait_us:0..5000=0]\n",
            argv[0]);
        return 2;
    }
    const int threads = static_cast<int>(parsed_threads);
    const int batch_size = static_cast<int>(parsed_batch_size);
    const int cas = static_cast<int>(parsed_cas);

    std::vector<std::string> keys;
    keys.reserve(static_cast<size_t>(total));
    for (uint64_t i = 0; i < total; ++i) {
        char key[32];
        std::snprintf(key, sizeof(key), "wm%010llu",
            static_cast<unsigned long long>(i));
        keys.emplace_back(key);
    }

    fs::path dir;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_wal_manifest_batch", &dir, &ec)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n",
            ec.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup cleanup(dir);

    std::vector<std::vector<uint64_t>> thread_latencies(static_cast<size_t>(threads));
    std::atomic<int> ready{ 0 };
    std::atomic<bool> start{ false };
    std::atomic<uint64_t> errors{ 0 };
    std::mutex error_mu;
    std::string first_error;
    lsm::Stats before_stats;
    lsm::Stats after_stats;
    double elapsed_seconds = 0.0;
    const std::string value(25, 'x');
    bool measurement_ok = true;

    try {
        {
            lsm::DB db(MakeOptions(dir, cas, static_cast<size_t>(manifest_limit),
                static_cast<uint32_t>(manifest_wait_us), total));
            const uint64_t base = total / static_cast<uint64_t>(threads);
            const uint64_t remainder = total % static_cast<uint64_t>(threads);
            std::vector<std::thread> writers;
            writers.reserve(static_cast<size_t>(threads));
            for (int t = 0; t < threads; ++t) {
                const uint64_t begin = static_cast<uint64_t>(t) * base +
                    std::min(static_cast<uint64_t>(t), remainder);
                const uint64_t count = base +
                    (static_cast<uint64_t>(t) < remainder ? 1u : 0u);
                const uint64_t batch_count = (count + static_cast<uint64_t>(batch_size) - 1) /
                    static_cast<uint64_t>(batch_size);
                thread_latencies[static_cast<size_t>(t)].reserve(
                    static_cast<size_t>(batch_count));
                writers.emplace_back([&, t, begin, count] {
                    lsm::WriteBatch batch;
                    batch.entries.reserve(static_cast<size_t>(std::min<uint64_t>(
                        static_cast<uint64_t>(batch_size), count)));
                    ready.fetch_add(1, std::memory_order_release);
                    while (!start.load(std::memory_order_acquire))
                        std::this_thread::yield();

                    auto write_batch = [&]() {
                        const auto t0 = Clock::now();
                        const lsm::Status st = db.Write(batch);
                        const auto t1 = Clock::now();
                        thread_latencies[static_cast<size_t>(t)].push_back(
                            static_cast<uint64_t>(std::chrono::duration_cast<
                                std::chrono::nanoseconds>(t1 - t0).count()));
                        if (!st.ok()) {
                            errors.fetch_add(1, std::memory_order_relaxed);
                            std::lock_guard lock(error_mu);
                            if (first_error.empty()) first_error = st.ToString();
                            return false;
                        }
                        batch.Clear();
                        return true;
                    };

                    for (uint64_t i = 0; i < count; ++i) {
                        batch.Put(keys[static_cast<size_t>(begin + i)], value);
                        if (batch.Count() >= static_cast<size_t>(batch_size) &&
                            !write_batch()) return;
                    }
                    if (!batch.Empty()) (void)write_batch();
                });
            }
            while (ready.load(std::memory_order_acquire) != threads)
                std::this_thread::yield();
            before_stats = db.GetStats();
            const auto t0 = Clock::now();
            start.store(true, std::memory_order_release);
            for (auto& writer : writers) writer.join();
            elapsed_seconds = std::chrono::duration<double>(Clock::now() - t0).count();
            after_stats = db.GetStats(true);
        }

        std::vector<uint64_t> all_latencies;
        size_t expected_samples = 0;
        for (const auto& per_thread : thread_latencies) {
            expected_samples += per_thread.size();
            all_latencies.insert(all_latencies.end(), per_thread.begin(), per_thread.end());
        }
        const uint64_t expected_batches = ExpectedWriteBatches(total, threads, batch_size);
        const uint64_t puts_delta = after_stats.puts >= before_stats.puts
            ? after_stats.puts - before_stats.puts : 0;
        const auto& wp = after_stats.write_path;

        // The WAL sync-call counter is intentionally gated by collect_write_path_stats.
        // Keep instrumentation disabled in the throughput run; count durable descriptors
        // directly and validate the worker's own batch/edit accounting instead.
        const bool counters_valid = errors.load(std::memory_order_relaxed) == 0 &&
            first_error.empty() && elapsed_seconds > 0.0 && puts_delta == total &&
            expected_samples == expected_batches && wp.wal_manifest_boundary_descriptors > 0 &&
            wp.wal_manifest_boundary_batches > 0 &&
            wp.wal_manifest_outstanding_descriptors == 0 &&
            wp.wal_manifest_boundary_batch_failures == 0 &&
            wp.wal_manifest_boundary_descriptors >= wp.wal_manifest_boundary_batches &&
            wp.wal_manifest_batch_limit_descriptors == manifest_limit &&
            wp.wal_manifest_batch_wait_us == manifest_wait_us &&
            wp.wal_manifest_batch_wait_timeouts <= wp.wal_manifest_batch_wait_calls &&
            wp.wal_manifest_max_batch_descriptors <= manifest_limit &&
            wp.wal_manifest_batched_descriptors ==
                wp.wal_manifest_boundary_descriptors - wp.wal_manifest_boundary_batches &&
            wp.wal_manifest_edit_failures == 0 &&
            wp.wal_manifest_edit_successes + wp.wal_manifest_edit_failures ==
                wp.wal_manifest_edit_attempts;
        if (!counters_valid) {
            std::fprintf(stderr,
                "invalid strict A/B sample: errors=%llu first_error=%s puts=%llu/%llu "
                "write_batches=%zu/%llu descriptors=%llu outstanding=%llu "
                "boundary_batches=%llu batched_descriptors=%llu max_batch=%llu limit=%llu "
                "wait_us=%llu wait_calls=%llu wait_timeouts=%llu "
                "edit_attempts=%llu edit_successes=%llu edit_failures=%llu\n",
                static_cast<unsigned long long>(errors.load()), first_error.c_str(),
                static_cast<unsigned long long>(puts_delta), static_cast<unsigned long long>(total),
                expected_samples, static_cast<unsigned long long>(expected_batches),
                static_cast<unsigned long long>(wp.wal_manifest_boundary_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_outstanding_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_boundary_batches),
                static_cast<unsigned long long>(wp.wal_manifest_batched_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_max_batch_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_batch_limit_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_batch_wait_us),
                static_cast<unsigned long long>(wp.wal_manifest_batch_wait_calls),
                static_cast<unsigned long long>(wp.wal_manifest_batch_wait_timeouts),
                static_cast<unsigned long long>(wp.wal_manifest_edit_attempts),
                static_cast<unsigned long long>(wp.wal_manifest_edit_successes),
                static_cast<unsigned long long>(wp.wal_manifest_edit_failures));
            measurement_ok = false;
        } else {
            const Percentiles latency = Summarize(std::move(all_latencies));
            const double mib = static_cast<double>(total * 37ull) / (1024.0 * 1024.0);
            std::printf(
                "[wal-manifest-ab] threads=%d batch_size=%d records=%llu cas=%d "
                "sync_wal=1 sync_interval_us=0 bytes_per_sync=0 manifest_limit=%llu manifest_wait_us=%llu "
                "seconds=%.6f records_per_second=%.1f payload_MiB_per_second=%.2f "
                "write_batches=%llu batch_latency_ns_p50=%llu batch_latency_ns_p95=%llu "
                "batch_latency_ns_p99=%llu batch_latency_ns_max=%llu "
                "wal_sync_counter=disabled boundary_descriptors=%llu boundary_callback_batches=%llu "
                "batched_descriptors=%llu max_manifest_batch=%llu manifest_batch_failures=%llu "
                "outstanding_descriptors=%llu manifest_edit_attempts=%llu "
                "manifest_edit_successes=%llu manifest_edit_failures=%llu "
                "noop_batches=%llu peak_outstanding_descriptors=%llu peak_outstanding_bytes=%llu "
                "manifest_wait_calls=%llu manifest_wait_timeouts=%llu manifest_wait_ns=%llu "
                "recovery_check=outside_timed_window accounting=valid\n",
                threads, batch_size, static_cast<unsigned long long>(total), cas,
                static_cast<unsigned long long>(manifest_limit),
                static_cast<unsigned long long>(manifest_wait_us), elapsed_seconds,
                static_cast<double>(total) / elapsed_seconds, mib / elapsed_seconds,
                static_cast<unsigned long long>(expected_batches),
                static_cast<unsigned long long>(latency.p50_ns),
                static_cast<unsigned long long>(latency.p95_ns),
                static_cast<unsigned long long>(latency.p99_ns),
                static_cast<unsigned long long>(latency.max_ns),
                static_cast<unsigned long long>(wp.wal_manifest_boundary_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_boundary_batches),
                static_cast<unsigned long long>(wp.wal_manifest_batched_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_max_batch_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_boundary_batch_failures),
                static_cast<unsigned long long>(wp.wal_manifest_outstanding_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_edit_attempts),
                static_cast<unsigned long long>(wp.wal_manifest_edit_successes),
                static_cast<unsigned long long>(wp.wal_manifest_edit_failures),
                static_cast<unsigned long long>(wp.wal_manifest_noop_batches),
                static_cast<unsigned long long>(wp.wal_manifest_peak_outstanding_descriptors),
                static_cast<unsigned long long>(wp.wal_manifest_peak_outstanding_bytes),
                static_cast<unsigned long long>(wp.wal_manifest_batch_wait_calls),
                static_cast<unsigned long long>(wp.wal_manifest_batch_wait_timeouts),
                static_cast<unsigned long long>(wp.wal_manifest_batch_wait_ns));
        }

        // The benchmark's timing excludes reopen/verification. Reopen is still a
        // hard validity gate: every acknowledged key/value must survive recovery.
        if (measurement_ok) {
            lsm::DB reopened(MakeOptions(dir, cas,
                static_cast<size_t>(manifest_limit),
                static_cast<uint32_t>(manifest_wait_us), total));
            std::string recovered;
            for (uint64_t i = 0; i < total; ++i) {
                if (!reopened.Get(keys[static_cast<size_t>(i)], &recovered).ok() ||
                    recovered != value) {
                    std::fprintf(stderr, "recovery mismatch at record=%llu\n",
                        static_cast<unsigned long long>(i));
                    measurement_ok = false;
                    break;
                }
            }
            if (measurement_ok)
                std::printf("[wal-manifest-ab-recovery] records=%llu result=PASS\n",
                    static_cast<unsigned long long>(total));
        }
    }
    catch (const std::exception& e) {
        std::fprintf(stderr, "benchmark exception: %s\n", e.what());
        measurement_ok = false;
    }
    catch (...) {
        std::fprintf(stderr, "benchmark exception: unknown\n");
        measurement_ok = false;
    }

    fs::remove_all(dir, ec);
    return measurement_ok && !ec ? 0 : 1;
}
