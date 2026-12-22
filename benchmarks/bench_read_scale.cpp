// ============================================================================
// 文件: benchmarks/bench_read_scale.cpp
// 模块: 稳定 SST 布局下 Get 并发伸缩性
//
// 数据写入后显式 Flush；全键先统一预热，线程创建和启动屏障在计时外。
// 各线程分片覆盖全量 key（含余数），核验 value、Get 计数和逻辑 block 统计。
// 本基准不声称测量 immutable memtable 堆积；该场景需独立受控负载。
// ============================================================================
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
#include <utility>
#include <vector>
#include "lsm/db.h"
#include "lsm/options.h"

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
static double Seconds(Clock::time_point t) {
    return std::chrono::duration<double>(Clock::now() - t).count();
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
int main(int argc, char** argv) {
    const int total = argc > 1 ? std::atoi(argv[1]) : 2000000;
    const int mt_entries = argc > 2 ? std::atoi(argv[2]) : 400000;
    if (total < 100 || total > 10000000 || mt_entries < 100 ||
        mt_entries > total * 2) {
        std::fprintf(stderr, "usage: %s [total:100..10000000] [memtable_entries:100..2*total; max 256 flush files]\n", argv[0]);
        return 2;
    }
    const int estimated_flushes = (total + mt_entries - 1) / mt_entries;
    if (estimated_flushes > 256) {
        std::fprintf(stderr, "estimated flush file count exceeds 256; increase memtable_entries\n");
        return 2;
    }
    const fs::path dir = fs::temp_directory_path() / ("lsm_read_scale-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    std::error_code ec;
    fs::remove_all(dir, ec);
    if (ec) return 1;
    fs::create_directories(dir, ec);
    if (ec) return 1;
    bool ok = true;
    size_t stable_l0_files = 0;
    std::vector<size_t> stable_level_files;
    uint64_t stable_flushes = 0;
    uint64_t stable_compactions = 0;
    {
        lsm::Options opt;
        opt.db_path = dir.string();
        opt.memtable_entries = static_cast<size_t>(mt_entries);
        // 一个完整 MemTable 达到 entry 阈值时会自动轮转；显式 Flush 还可能
        // 固化最后的空/残余代际，因此实际 L0 输出最多比 ceil(total/entries) 多一。
        // 再留一个完整阈值余量，保证任何 Flush 通知唤醒后台循环时 L0 仍低于触发线。
        const int estimated_flushes = (total + mt_entries - 1) / mt_entries;
        opt.level0_trigger = std::max(4, estimated_flushes + 2);
        opt.bg_interval_ms = 3600000;
        lsm::DB db(opt);
        const std::string expected(25, 'x');
        std::vector<std::string> keys(static_cast<size_t>(total));
        for (int i = 0; i < total; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "key%08d", i);
            keys[static_cast<size_t>(i)] = key;
            if (!db.Put(keys[static_cast<size_t>(i)], expected).ok()) {
                std::fprintf(stderr, "Put failed at %d\n", i);
                ok = false;
                break;
            }
        }
        if (ok && !db.Flush().ok()) ok = false;
        // 本基准刻意将 level0_trigger 设为高于 Flush 实际产出的 L0 文件数，
        // 因为 Flush 会通知后台循环立即唤醒，bg_interval_ms 不能阻止这次唤醒。
        // 此处验证阈值严格高于实际布局，而不是仅依据估算值认为没有压缩任务。
        if (ok) {
            const auto layout = db.GetStats(true);
            const size_t l0_files = layout.level_files.empty() ? 0 : layout.level_files[0];
            std::printf("[read-scale-layout] mode=flushed-multi-L0-SST L0_files=%zu trigger=%d pending_bytes=%llu "
                "flushes=%llu compactions=%llu\n",
                l0_files, opt.level0_trigger,
                static_cast<unsigned long long>(layout.pending_compaction_bytes),
                static_cast<unsigned long long>(layout.flushes),
                static_cast<unsigned long long>(layout.compactions));
            // 稳定读布局要求没有进行中的维护；L0 文件数还必须低于触发阈值，
            // 避免 Flush 通知唤醒后台线程后在读测期间开始 Compaction。
            if (l0_files >= static_cast<size_t>(opt.level0_trigger) ||
                layout.pending_compaction_bytes != 0 || layout.immutable_memtables != 0 ||
                layout.compactions != 0) {
                std::fprintf(stderr,
                    "read-scale layout is not below compaction trigger: L0=%zu trigger=%d pending=%llu immutable=%zu compactions=%llu\n",
                    l0_files, opt.level0_trigger,
                    static_cast<unsigned long long>(layout.pending_compaction_bytes),
                    layout.immutable_memtables,
                    static_cast<unsigned long long>(layout.compactions));
                ok = false;
            }
            stable_l0_files = l0_files;
            stable_level_files = layout.level_files;
            stable_flushes = layout.flushes;
            stable_compactions = layout.compactions;
        }
        // Warm the full key set before comparing concurrency levels.
        std::string value;
        if (ok) {
            for (const auto& key : keys) {
                const auto st = db.Get(key, &value);
                if (!st.ok() || value != expected) { ok = false; break; }
            }
        }
        for (int threads : {1, 2, 4, 8, 16}) {
            if (!ok) break;
            std::vector<double> ops_s, block_reads_get, block_bytes_get;
            for (int round = 0; round < 3; ++round) {
                std::atomic<int> ready{0};
                std::atomic<bool> start{false};
                std::atomic<uint64_t> hits{0}, errors{0};
                std::vector<std::thread> workers;
                const size_t base = keys.size() / static_cast<size_t>(threads);
                const size_t rem = keys.size() % static_cast<size_t>(threads);
                for (int t = 0; t < threads; ++t) {
                    const size_t begin = static_cast<size_t>(t) * base +
                        std::min(static_cast<size_t>(t), rem);
                    const size_t count = base + (static_cast<size_t>(t) < rem ? 1u : 0u);
                    workers.emplace_back([&, begin, count] {
                        std::string got;
                        ready.fetch_add(1, std::memory_order_release);
                        while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                        for (size_t i = 0; i < count; ++i) {
                            const auto st = db.Get(keys[begin + i], &got);
                            if (st.ok() && got == expected) hits.fetch_add(1, std::memory_order_relaxed);
                            else errors.fetch_add(1, std::memory_order_relaxed);
                        }
                    });
                }
                while (ready.load(std::memory_order_acquire) != threads) std::this_thread::yield();
                const auto before = db.GetStats(true);
                const auto t0 = Clock::now();
                start.store(true, std::memory_order_release);
                for (auto& worker : workers) worker.join();
                const double seconds = Seconds(t0);
                const auto after = db.GetStats(true);
                const size_t after_l0_files =
                    after.level_files.empty() ? 0 : after.level_files[0];
                if (seconds <= 0.0 || errors.load() != 0 ||
                    hits.load() != static_cast<uint64_t>(total) ||
                    after.gets < before.gets ||
                    after.gets - before.gets != static_cast<uint64_t>(total) ||
                    after.block_reads < before.block_reads ||
                    after.block_read_bytes < before.block_read_bytes ||
                    after_l0_files != stable_l0_files ||
                    before.level_files != stable_level_files ||
                    after.level_files != stable_level_files ||
                    before.flushes != stable_flushes || after.flushes != stable_flushes ||
                    after.pending_compaction_bytes != 0 ||
                    after.immutable_memtables != 0 ||
                    after.compactions != stable_compactions) {
                    std::fprintf(stderr,
                        "read scale invalid threads=%d round=%d errors=%llu hits=%llu L0=%zu/%zu pending=%llu immutable=%zu compactions=%llu/%llu\n",
                        threads, round + 1, static_cast<unsigned long long>(errors.load()),
                        static_cast<unsigned long long>(hits.load()), after_l0_files, stable_l0_files,
                        static_cast<unsigned long long>(after.pending_compaction_bytes),
                        after.immutable_memtables,
                        static_cast<unsigned long long>(after.compactions),
                        static_cast<unsigned long long>(stable_compactions));
                    ok = false;
                    break;
                }
                ops_s.push_back(static_cast<double>(total) / seconds);
                block_reads_get.push_back(static_cast<double>(
                    after.block_reads - before.block_reads) / total);
                block_bytes_get.push_back(static_cast<double>(
                    after.block_read_bytes - before.block_read_bytes) / total);
            }
            if (ok) std::printf("[read-scale] threads=%d rounds=%zu ops/s median=%.0f MAD=%.0f "
                "logical_block_reads/get median=%.4f logical_block_bytes/get median=%.1f\n",
                threads, ops_s.size(), Median(ops_s), Mad(ops_s),
                Median(block_reads_get), Median(block_bytes_get));
        }
    }
    fs::remove_all(dir, ec);
    return ok && !ec ? 0 : 1;
}
