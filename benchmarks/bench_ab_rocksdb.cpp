// ============================================================================
// 文件: benchmarks/bench_ab_rocksdb.cpp
// 模块: A/B 对比基准（本库 vs RocksDB）
// 职责: 在完全相同的负载、环境、口径下对比本库与 RocksDB 的写/读/混合
//       吞吐与延迟，为阶段一改进提供可靠的量化基线。
//
// 设计要点:
//   - 统一负载: 相同键数、相同线程数、相同 value 大小、相同 sync 设置
//   - 统一口径: 吞吐=ops/s，延迟=µs 分位（p50/p95/p99）
//   - 多轮取中位: 默认 5 轮，取中位数消除抖动
//   - 公平配置: 两库均用合理默认参数
//   - 每线程独立延迟采样器，join 后合并，避免锁争用污染
//   - 临时目录: 每轮独立目录，测完清理
// ============================================================================
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

// RocksDB
#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/table.h>

// 本库
#include "lsm/db.h"
#include "lsm/write_batch.h"

using Clock = std::chrono::steady_clock;

static double SecsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

// ----------------------------------------------------------------------------
// 延迟采样器（单线程使用，无锁）
// ----------------------------------------------------------------------------
struct LatencySampler {
    std::vector<uint64_t> samples; // µs
    int interval = 64;
    int counter = 0;

    void record(Clock::time_point t0) {
        if (++counter % interval == 0) {
            uint64_t us = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    Clock::now() - t0).count());
            samples.push_back(us);
        }
    }
};

// 合并多个线程的采样器，输出分位
static void ReportLatency(const char* phase, std::vector<LatencySampler>& samplers) {
    std::vector<uint64_t> all;
    for (auto& s : samplers) {
        all.insert(all.end(), s.samples.begin(), s.samples.end());
    }
    if (all.empty()) { std::printf("[%s-LAT] no samples\n", phase); return; }
    std::sort(all.begin(), all.end());
    size_t n = all.size();
    std::printf("[%s-LAT] n=%zu min=%lluus p50=%lluus p95=%lluus p99=%lluus max=%lluus\n",
        phase, n,
        (unsigned long long)all[0],
        (unsigned long long)all[n/2],
        (unsigned long long)all[n*95/100],
        (unsigned long long)all[n*99/100],
        (unsigned long long)all[n-1]);
}

// 从多个采样器提取 p99
static uint64_t GetP99(std::vector<LatencySampler>& samplers) {
    std::vector<uint64_t> all;
    for (auto& s : samplers) {
        all.insert(all.end(), s.samples.begin(), s.samples.end());
    }
    if (all.empty()) return 0;
    std::sort(all.begin(), all.end());
    return all[all.size()*99/100];
}

// ----------------------------------------------------------------------------
// 基准参数
// ----------------------------------------------------------------------------
struct BenchParams {
    int threads = 8;
    int keys_per_thread = 200000;
    int value_size = 64;
    bool sync_wal = false;
    int rounds = 5;
    int compaction_threads = -1;  // -1 = 默认值; >=1 = 覆盖
    std::string root_dir;
};

// ----------------------------------------------------------------------------
static std::string MakeKey(int thread_id, int idx) {
    char buf[32];
    int n = std::snprintf(buf, sizeof(buf), "key_%06d_%07d", thread_id, idx);
    return std::string(buf, n);
}

static std::string MakeValue(int size) {
    return std::string(size, 'v');
}

// ----------------------------------------------------------------------------
struct OurResult {
    double write_ops = 0;
    double read_ops = 0;
    double mixed_ops = 0;
    uint64_t write_p99 = 0;
    uint64_t read_p99 = 0;
    uint64_t mixed_p99 = 0;
};

// ----------------------------------------------------------------------------
// 本库基准
// ----------------------------------------------------------------------------
static OurResult BenchOur(const BenchParams& p, const std::string& db_path) {
    OurResult r{};

    lsm::Options opt;
    opt.db_path = db_path;
    opt.sync_wal = p.sync_wal;
    // 公平对齐：sync=false 时关闭预算刷盘（默认 10000µs 会每 10ms 后台 fsync，
    // 而 RocksDB sync=false 完全不 fsync——两库 sync 语义须一致，否则写对比失真）。
    opt.wal_sync_interval_us = 0;
    if (p.compaction_threads >= 1) opt.compaction_threads = p.compaction_threads;
    std::unique_ptr<lsm::DB> db;
    try {
        db = std::make_unique<lsm::DB>(opt);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "Our: Open failed: %s\n", e.what());
        return r;
    }

    std::string val = MakeValue(p.value_size);

    // --- 写阶段 ---
    {
        std::vector<std::thread> workers;
        std::vector<LatencySampler> samplers(p.threads);

        auto t0 = Clock::now();
        for (int t = 0; t < p.threads; ++t) {
            workers.emplace_back([&, t]() {
                std::string k;
                for (int i = 0; i < p.keys_per_thread; ++i) {
                    k = MakeKey(t, i);
                    auto s0 = Clock::now();
                    db->Put(k, val);
                    samplers[t].record(s0);
                }
            });
        }
        for (auto& w : workers) w.join();
        double secs = SecsSince(t0);
        r.write_ops = (double)(p.threads * p.keys_per_thread) / secs;
        r.write_p99 = GetP99(samplers);
    }

    // --- 读阶段 ---
    {
        std::vector<std::thread> workers;
        std::vector<LatencySampler> samplers(p.threads);

        auto t0 = Clock::now();
        for (int t = 0; t < p.threads; ++t) {
            workers.emplace_back([&, t]() {
                std::string v;
                std::mt19937 rng(t * 12345);
                for (int i = 0; i < p.keys_per_thread; ++i) {
                    int ki = rng() % p.keys_per_thread;
                    auto s0 = Clock::now();
                    db->Get(MakeKey(t, ki), &v);
                    samplers[t].record(s0);
                }
            });
        }
        for (auto& w : workers) w.join();
        double secs = SecsSince(t0);
        r.read_ops = (double)(p.threads * p.keys_per_thread) / secs;
        r.read_p99 = GetP99(samplers);
    }

    // 读阶段后输出 block cache 命中率（诊断读吞吐波动来源）
    {
        auto st = db->GetStats();
        uint64_t total = st.block_reads + st.block_cache_hits;
        double hit_rate = total > 0 ? 100.0 * st.block_cache_hits / total : 0.0;
        std::fprintf(stderr, "  [CACHE] block_reads=%llu cache_hits=%llu hit_rate=%.1f%%\n",
            (unsigned long long)st.block_reads, (unsigned long long)st.block_cache_hits, hit_rate);
    }

    // --- 混合阶段 ---
    {
        std::vector<std::thread> workers;
        std::vector<LatencySampler> samplers(p.threads);

        auto t0 = Clock::now();
        for (int t = 0; t < p.threads; ++t) {
            workers.emplace_back([&, t]() {
                std::string v, k;
                std::mt19937 rng(t * 99999);
                for (int i = 0; i < p.keys_per_thread; ++i) {
                    auto s0 = Clock::now();
                    if (i % 2 == 0) {
                        k = MakeKey(t + 100, i);
                        db->Put(k, val);
                    } else {
                        int ki = rng() % p.keys_per_thread;
                        db->Get(MakeKey(t, ki), &v);
                    }
                    samplers[t].record(s0);
                }
            });
        }
        for (auto& w : workers) w.join();
        double secs = SecsSince(t0);
        r.mixed_ops = (double)(p.threads * p.keys_per_thread) / secs;
        r.mixed_p99 = GetP99(samplers);
    }

    db.reset();
    std::filesystem::remove_all(db_path);
    return r;
}

// ----------------------------------------------------------------------------
// RocksDB 基准
// ----------------------------------------------------------------------------
static OurResult BenchRocks(const BenchParams& p, const std::string& db_path) {
    OurResult r{};

    rocksdb::DB* db_ptr = nullptr;
    rocksdb::Options opt;
    opt.create_if_missing = true;
    // 公平对齐本库默认配置（与 BenchOur 的 Options 默认值逐项对应，
    // 见 include/lsm/options.h），避免默认参数不对称污染对比：
    //   写缓冲 64MiB、immutable 8 个、L0 触发 4、SST 2MiB、L1 64MiB、
    //   倍增 10、无压缩、后台 2 作业、块缓存 256MiB。
    opt.write_buffer_size = 64ull * 1024 * 1024;           // = memtable_bytes
    opt.max_write_buffer_number = 8;                       // = immutable_stop_threshold
    opt.level0_file_num_compaction_trigger = 4;            // = level0_trigger
    opt.target_file_size_base = 2ull * 1024 * 1024;        // = max_file_size
    opt.max_bytes_for_level_base = 64ull * 1024 * 1024;    // = max_bytes_for_level_base
    opt.max_bytes_for_level_multiplier = 10;               // = max_bytes_for_level_multiplier
    opt.compression = rocksdb::kNoCompression;             // = compression=kNone
    opt.max_background_jobs = 2;                           // = flush_threads(1)+compaction_threads(1)
    rocksdb::BlockBasedTableOptions table_options;
    table_options.block_cache = rocksdb::NewLRUCache(256ull * 1024 * 1024);  // = block_cache_capacity=256MiB
    opt.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_options));

    rocksdb::WriteOptions wo;
    wo.sync = p.sync_wal;

    rocksdb::Status s = rocksdb::DB::Open(opt, db_path, &db_ptr);
    if (!s.ok()) { std::fprintf(stderr, "RocksDB: Open failed: %s\n", s.ToString().c_str()); return r; }
    std::unique_ptr<rocksdb::DB> db(db_ptr);

    std::string val = MakeValue(p.value_size);

    // --- 写阶段 ---
    {
        std::vector<std::thread> workers;
        std::vector<LatencySampler> samplers(p.threads);

        auto t0 = Clock::now();
        for (int t = 0; t < p.threads; ++t) {
            workers.emplace_back([&, t]() {
                std::string k;
                for (int i = 0; i < p.keys_per_thread; ++i) {
                    k = MakeKey(t, i);
                    auto s0 = Clock::now();
                    db->Put(wo, k, val);
                    samplers[t].record(s0);
                }
            });
        }
        for (auto& w : workers) w.join();
        double secs = SecsSince(t0);
        r.write_ops = (double)(p.threads * p.keys_per_thread) / secs;
        r.write_p99 = GetP99(samplers);
    }

    // --- 读阶段 ---
    {
        std::vector<std::thread> workers;
        std::vector<LatencySampler> samplers(p.threads);
        rocksdb::ReadOptions ro;

        auto t0 = Clock::now();
        for (int t = 0; t < p.threads; ++t) {
            workers.emplace_back([&, t]() {
                std::string v;
                std::mt19937 rng(t * 12345);
                for (int i = 0; i < p.keys_per_thread; ++i) {
                    int ki = rng() % p.keys_per_thread;
                    auto s0 = Clock::now();
                    db->Get(ro, MakeKey(t, ki), &v);
                    samplers[t].record(s0);
                }
            });
        }
        for (auto& w : workers) w.join();
        double secs = SecsSince(t0);
        r.read_ops = (double)(p.threads * p.keys_per_thread) / secs;
        r.read_p99 = GetP99(samplers);
    }

    // --- 混合阶段 ---
    {
        std::vector<std::thread> workers;
        std::vector<LatencySampler> samplers(p.threads);
        rocksdb::ReadOptions ro;

        auto t0 = Clock::now();
        for (int t = 0; t < p.threads; ++t) {
            workers.emplace_back([&, t]() {
                std::string v, k;
                std::mt19937 rng(t * 99999);
                for (int i = 0; i < p.keys_per_thread; ++i) {
                    auto s0 = Clock::now();
                    if (i % 2 == 0) {
                        k = MakeKey(t + 100, i);
                        db->Put(wo, k, val);
                    } else {
                        int ki = rng() % p.keys_per_thread;
                        db->Get(ro, MakeKey(t, ki), &v);
                    }
                    samplers[t].record(s0);
                }
            });
        }
        for (auto& w : workers) w.join();
        double secs = SecsSince(t0);
        r.mixed_ops = (double)(p.threads * p.keys_per_thread) / secs;
        r.mixed_p99 = GetP99(samplers);
    }

    db.reset();
    std::filesystem::remove_all(db_path);
    return r;
}

// ----------------------------------------------------------------------------
static double Median(std::vector<double>& v) {
    std::sort(v.begin(), v.end());
    return v[v.size() / 2];
}

static uint64_t MedianU64(std::vector<uint64_t>& v) {
    std::sort(v.begin(), v.end());
    return v[v.size() / 2];
}

int main(int argc, char** argv) {
    BenchParams p;
    if (argc > 1) p.threads = std::atoi(argv[1]);
    if (argc > 2) p.keys_per_thread = std::atoi(argv[2]);
    if (argc > 3) p.value_size = std::atoi(argv[3]);
    if (argc > 4) p.sync_wal = std::atoi(argv[4]) != 0;
    if (argc > 5) p.rounds = std::atoi(argv[5]);
    if (argc > 6) p.compaction_threads = std::atoi(argv[6]);
    if (argc > 7) p.root_dir = argv[7];
    if (p.root_dir.empty()) p.root_dir = std::filesystem::temp_directory_path().string();

    std::printf("=== A/B Benchmark: Our LSM vs RocksDB v9.11.2 ===\n");
    std::printf("  threads=%d  keys/thread=%d  value=%dB  sync=%d  rounds=%d  compaction_threads=%d\n",
        p.threads, p.keys_per_thread, p.value_size, (int)p.sync_wal, p.rounds, p.compaction_threads);
    std::printf("  root=%s\n\n", p.root_dir.c_str());

    std::vector<double> our_w, our_r, our_m;
    std::vector<double> rdb_w, rdb_r, rdb_m;
    std::vector<uint64_t> our_w_p99, our_r_p99, our_m_p99;
    std::vector<uint64_t> rdb_w_p99, rdb_r_p99, rdb_m_p99;

    for (int round = 0; round < p.rounds; ++round) {
        std::printf("--- Round %d/%d ---\n", round + 1, p.rounds);

        std::fflush(stdout);

        // 本库
        {
            std::string path = p.root_dir + "/ab_our_r" + std::to_string(round);
            std::filesystem::remove_all(path);
            auto r = BenchOur(p, path);
            std::printf("  Our:  write=%.0fops/s read=%.0fops/s mixed=%.0fops/s  wp99=%lluus rp99=%lluus mp99=%lluus\n",
                r.write_ops, r.read_ops, r.mixed_ops,
                (unsigned long long)r.write_p99, (unsigned long long)r.read_p99, (unsigned long long)r.mixed_p99);
            std::fflush(stdout);
            our_w.push_back(r.write_ops); our_r.push_back(r.read_ops); our_m.push_back(r.mixed_ops);
            our_w_p99.push_back(r.write_p99); our_r_p99.push_back(r.read_p99); our_m_p99.push_back(r.mixed_p99);
        }

        // RocksDB
        {
            std::string path = p.root_dir + "/ab_rdb_r" + std::to_string(round);
            std::filesystem::remove_all(path);
            auto r = BenchRocks(p, path);
            std::printf("  Rocks: write=%.0fops/s read=%.0fops/s mixed=%.0fops/s  wp99=%lluus rp99=%lluus mp99=%lluus\n",
                r.write_ops, r.read_ops, r.mixed_ops,
                (unsigned long long)r.write_p99, (unsigned long long)r.read_p99, (unsigned long long)r.mixed_p99);
            std::fflush(stdout);
            rdb_w.push_back(r.write_ops); rdb_r.push_back(r.read_ops); rdb_m.push_back(r.mixed_ops);
            rdb_w_p99.push_back(r.write_p99); rdb_r_p99.push_back(r.read_p99); rdb_m_p99.push_back(r.mixed_p99);
        }
    }

    double ow = Median(our_w), or_ = Median(our_r), om = Median(our_m);
    double rw = Median(rdb_w), rr = Median(rdb_r), rm = Median(rdb_m);
    uint64_t ow99 = MedianU64(our_w_p99), or99 = MedianU64(our_r_p99), om99 = MedianU64(our_m_p99);
    uint64_t rw99 = MedianU64(rdb_w_p99), rr99 = MedianU64(rdb_r_p99), rm99 = MedianU64(rdb_m_p99);

    std::printf("\n=== Summary (median of %d rounds) ===\n", p.rounds);
    std::printf("              WRITE           READ            MIXED\n");
    std::printf("  Our:   %8.0fops/s p99=%5lluus  %8.0fops/s p99=%5lluus  %8.0fops/s p99=%5lluus\n",
        ow, (unsigned long long)ow99, or_, (unsigned long long)or99, om, (unsigned long long)om99);
    std::printf("  Rocks: %8.0fops/s p99=%5lluus  %8.0fops/s p99=%5lluus  %8.0fops/s p99=%5lluus\n",
        rw, (unsigned long long)rw99, rr, (unsigned long long)rr99, rm, (unsigned long long)rm99);
    if (rw > 0 && rr > 0 && rm > 0) {
        std::printf("  Ratio: %8.2fx          %8.2fx          %8.2fx\n", ow/rw, or_/rr, om/rm);
    }

    return 0;
}
