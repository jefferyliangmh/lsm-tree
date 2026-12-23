// ============================================================================
// 文件: benchmarks/bench_ab_rocksdb.cpp
// 模块: A/B 对比基准（本库 vs RocksDB）
//
// 这个程序回答两个不同的问题，不要混在一张表里：
//
//   matched（默认）
//     同一资源预算、同一读路径特性、同一持久化语义。
//     用来回答「实现差距」，不是「谁的默认配置更适合自己」。
//     对齐项：64MiB 写缓冲 × 8、L0 触发 4、SST 2MiB、L1 64MiB、倍率 10、
//     无压缩、块 4KiB、restart 16、Bloom 10 bit/key、块缓存 256MiB 且
//     全部给数据块（high_pri=0）、索引/过滤器常驻不占数据缓存、
//     不用 mmap、不开 Direct I/O、点查校验 CRC、后台作业数两边相同。
//     RocksDB 的 L0 slowdown/stop 按「一次 flush 切出的文件数 × 8」抬高。
//     否则 64MiB memtable / 2MiB SST ≈ 32 个 L0 文件，会撞上 RocksDB
//     默认 stop=36，写停顿是配置事故，不是引擎差距。
//     本库 immutable_slowdown_threshold=0（slowdown 关闭）；RocksDB 没有
//     真正的关闭开关，slowdown 放到 stop-1，只留 1 个文件的缝。
//
//   recommended
//     各自的推荐/默认配置，只对齐持久化语义（sync=false 都不 fsync；
//     sync=true 都是返回前 fsync，本库关掉 10ms 预算刷盘）。
//     RocksDB：IncreaseParallelism + OptimizeLevelStyleCompaction(512MiB)
//     + Bloom(10) + 256MiB 块缓存。压缩保持 RocksDB 自己的默认
//     （链了 Snappy 就是 Snappy）。本库保持 Options 默认（无压缩、mmap 读）。
//     这组数字不能拿来声称「算法更快」。
//
// 负载（两边同一份预生成的键，计时区间里不再分配 key）:
//   写 → 读(后台可能还在归并) → Flush+排空归并 → 再读 → 覆盖写 → 混合
// 读和混合都核对返回值，错了整轮作废，不进中位数。
// 轮次交替谁先跑。延迟只在 1/64 的操作上取时，避免每次 Clock::now()。
// 线程在计时前创建，用闸门同时开跑。
//
// 用法:
//   lsm_bench_ab [threads=8] [keys_per_thread=200000] [value_size=64]
//                [sync=0] [rounds=5] [compaction_threads=-1] [root_dir]
//                [mode=matched|recommended|both]
//   mode 可以写在任意参数位置。compaction_threads 只在 matched 里同时作用于
//   两边（-1 = 1 个 flush + 1 个 compaction）。第 6 个参数如果不是整数，
//   按旧文档把它当成 root_dir。
//
// 注意: 默认数据量通常进得下内存，测的是内存速度不是磁盘。绝对 ops/s
// 不要和上游 db_bench 比；只看本进程里两个引擎的比值。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>
#include <utility>

#include <rocksdb/cache.h>
#include <rocksdb/db.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/options.h>
#include <rocksdb/table.h>
#include <rocksdb/version.h>

#include "lsm/db.h"

using Clock = std::chrono::steady_clock;

namespace {

constexpr uint64_t kMiB = 1024ull * 1024ull;
constexpr uint64_t kMemtableBytes = 64 * kMiB;
constexpr int kMaxWriteBuffers = 8;
constexpr int kL0Trigger = 4;
constexpr uint64_t kSstBytes = 2 * kMiB;
constexpr uint64_t kL1Bytes = 64 * kMiB;
constexpr double kLevelMultiplier = 10.0;
constexpr uint64_t kCacheBytes = 256 * kMiB;
constexpr int kBloomBits = 10;
constexpr size_t kBlockSize = 4096;
constexpr int kRestart = 16;
constexpr int kCacheShardBits = 8;
constexpr int kSampleInterval = 64;
constexpr uint64_t kRecommendedMemBudget = 512 * kMiB;

enum class Mode { kMatched, kRecommended };

struct Params {
    int threads = 8;
    int keys_per_thread = 200000;
    int value_size = 64;
    bool sync_wal = false;
    int rounds = 5;
    int compaction_threads = -1;  // matched only; <1 means 1
    Mode mode = Mode::kMatched;
    std::string root_dir;
};

struct Prepared {
    std::vector<std::vector<std::string>> keys;
    std::vector<std::vector<std::string>> mixed_keys;
    std::vector<std::vector<uint32_t>> read_idx;
    std::string fill;
    std::string overwritten;
    std::string mixed_value;
};

struct PhaseResult {
    double ops = 0;
    uint64_t p50 = 0;
    uint64_t p99 = 0;
    uint64_t errors = 0;
};

struct EngineResult {
    bool ok = false;
    std::string error;
    PhaseResult write, read_live, read_settled, overwrite, mixed;
    double settle_s = 0;
    std::string shape_after_write;
    std::string shape_after_settle;
    std::string shape_final;
};

static double SecsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

static uint64_t NsSince(Clock::time_point t0) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        Clock::now() - t0).count());
}

static int CompactThreads(const Params& p) {
    return p.compaction_threads >= 1 ? p.compaction_threads : 1;
}

// 64MiB 表按 2MiB 切开大约 32 个 L0 文件。停写线对齐到 8 张冻结表的体量，
// 而不是 RocksDB 默认的 36 个文件（大约一张表就停）。
static int L0StopFiles() {
    const int per_flush = static_cast<int>((kMemtableBytes + kSstBytes - 1) / kSstBytes);
    return std::max(kL0Trigger + 2, per_flush * kMaxWriteBuffers);
}

static const char* ModeName(Mode m) {
    return m == Mode::kMatched ? "matched" : "recommended";
}

static const char* CompressionName(rocksdb::CompressionType c) {
    switch (c) {
    case rocksdb::kNoCompression: return "none";
    case rocksdb::kSnappyCompression: return "snappy";
    case rocksdb::kZlibCompression: return "zlib";
    case rocksdb::kBZip2Compression: return "bzip2";
    case rocksdb::kLZ4Compression: return "lz4";
    case rocksdb::kLZ4HCCompression: return "lz4hc";
    case rocksdb::kXpressCompression: return "xpress";
    case rocksdb::kZSTD: return "zstd";
    case rocksdb::kZSTDNotFinalCompression: return "zstd-legacy";
    case rocksdb::kDisableCompressionOption: return "disabled";
    default: return "other";
    }
}

static bool ParseInt(const std::string& s, int* out) {
    if (s.empty()) return false;
    char* end = nullptr;
    const long v = std::strtol(s.c_str(), &end, 10);
    if (end == s.c_str() || *end != '\0') return false;
    *out = static_cast<int>(v);
    return true;
}

static uint64_t Percentile(std::vector<uint64_t> v, double p) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    const size_t rank = std::max<size_t>(1, static_cast<size_t>(
        std::ceil(p * static_cast<double>(v.size()))));
    return v[std::min(v.size() - 1, rank - 1)];
}

static double Median(std::vector<double> v) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    const size_t n = v.size();
    if (n % 2 == 1) return v[n / 2];
    return 0.5 * (v[n / 2 - 1] + v[n / 2]);
}

static uint64_t MedianU64(std::vector<uint64_t> v) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    const size_t n = v.size();
    if (n % 2 == 1) return v[n / 2];
    return (v[n / 2 - 1] + v[n / 2]) / 2;
}

static std::string MakeKey(int thread_id, int idx) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "key_%06d_%07d", thread_id, idx);
    return std::string(buf, n < 0 ? 0 : n);
}

static Prepared Prepare(const Params& p) {
    Prepared w;
    w.fill.assign(static_cast<size_t>(p.value_size), 'v');
    w.overwritten.assign(static_cast<size_t>(p.value_size), 'w');
    w.mixed_value.assign(static_cast<size_t>(p.value_size), 'm');
    w.keys.resize(static_cast<size_t>(p.threads));
    w.mixed_keys.resize(static_cast<size_t>(p.threads));
    w.read_idx.resize(static_cast<size_t>(p.threads));
    for (int t = 0; t < p.threads; ++t) {
        auto& keys = w.keys[static_cast<size_t>(t)];
        auto& mixed = w.mixed_keys[static_cast<size_t>(t)];
        auto& idx = w.read_idx[static_cast<size_t>(t)];
        keys.resize(static_cast<size_t>(p.keys_per_thread));
        mixed.resize(static_cast<size_t>(p.keys_per_thread));
        idx.resize(static_cast<size_t>(p.keys_per_thread));
        for (int i = 0; i < p.keys_per_thread; ++i) {
            keys[static_cast<size_t>(i)] = MakeKey(t, i);
            mixed[static_cast<size_t>(i)] = MakeKey(t + 10000, i);
        }
        std::mt19937 rng(static_cast<uint32_t>(t) * 12345u + 7u);
        for (int i = 0; i < p.keys_per_thread; ++i)
            idx[static_cast<size_t>(i)] = static_cast<uint32_t>(rng() % static_cast<uint32_t>(p.keys_per_thread));
    }
    return w;
}

// fn(thread, i) 返回 false 表示这一次操作失败（调用方自己记下原因）。
// 计时不含线程创建；每个线程只碰自己的采样向量。
template <class Fn>
static PhaseResult RunParallel(int threads, int n, Fn&& fn,
    bool balanced_mixed_sampling = false) {
    std::vector<std::vector<uint64_t>> samples(static_cast<size_t>(threads));
    std::atomic<uint64_t> errors{0};
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(threads));
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
            auto& mine = samples[static_cast<size_t>(t)];
            mine.reserve(static_cast<size_t>(n / kSampleInterval + 2));
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
            for (int i = 0; i < n; ++i) {
                // mixed workload uses even Put / odd Get. Sample the first index
                // of both classes every 128 total operations (1/64 per class).
                const bool sample = balanced_mixed_sampling
                    ? ((i % (2 * kSampleInterval)) < 2)
                    : ((i & (kSampleInterval - 1)) == 0);
                const auto t0 = sample ? Clock::now() : Clock::time_point{};
                const bool ok = fn(t, i);
                if (sample) mine.push_back(NsSince(t0));
                if (!ok) errors.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    while (ready.load(std::memory_order_acquire) < threads) std::this_thread::yield();
    const auto t0 = Clock::now();
    go.store(true, std::memory_order_release);
    for (auto& w : workers) w.join();

    PhaseResult r;
    r.errors = errors.load(std::memory_order_relaxed);
    const double secs = SecsSince(t0);
    const double total = static_cast<double>(threads) * static_cast<double>(n);
    std::vector<uint64_t> all;
    for (auto& s : samples) all.insert(all.end(), s.begin(), s.end());
    if (!(secs > 0.0) || !std::isfinite(secs) || all.empty()) { ++r.errors; return r; }
    r.ops = total / secs;
    r.p50 = Percentile(all, 0.50);
    r.p99 = Percentile(all, 0.99);
    return r;
}

struct ErrorSink {
    std::mutex mu;
    std::string first;
    void note(std::string e) {
        std::lock_guard<std::mutex> lk(mu);
        if (first.empty()) first = std::move(e);
    }
    std::string get() {
        std::lock_guard<std::mutex> lk(mu);
        return first;
    }
};

static std::string LevelList(const std::vector<size_t>& files, const std::vector<uint64_t>& bytes) {
    std::string s;
    const size_t n = std::max(files.size(), bytes.size());
    for (size_t i = 0; i < n; ++i) {
        const size_t f = i < files.size() ? files[i] : 0;
        const uint64_t b = i < bytes.size() ? bytes[i] : 0;
        if (f == 0 && b == 0) continue;
        if (!s.empty()) s += ' ';
        char buf[64];
        std::snprintf(buf, sizeof(buf), "L%zu:%zu/%lluB", i, f, static_cast<unsigned long long>(b));
        s += buf;
    }
    if (s.empty()) s = "(empty)";
    return s;
}

static uint64_t SumBytes(const std::vector<uint64_t>& v) {
    uint64_t n = 0;
    for (uint64_t x : v) n += x;
    return n;
}

static std::string PropLine(const std::string& text, const char* needle) {
    const auto pos = text.find(needle);
    if (pos == std::string::npos) return {};
    auto end = text.find('\n', pos);
    if (end == std::string::npos) end = text.size();
    return text.substr(pos, end - pos);
}

static bool Cleanup(const std::filesystem::path& path, std::string* err) {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    if (ec) {
        *err = "cleanup " + path.string() + ": " + ec.message();
        return false;
    }
    std::filesystem::create_directories(path.parent_path(), ec);
    if (ec) {
        *err = "mkdir " + path.parent_path().string() + ": " + ec.message();
        return false;
    }
    return true;
}

static void ConfigureOur(lsm::Options* opt, const Params& p, Mode mode, const std::string& path) {
    opt->db_path = path;
    opt->sync_wal = p.sync_wal;
    // sync=false：不要每 10ms 后台 fsync（RocksDB sync=false 完全不 fsync）。
    // sync=true：关掉预算刷盘，返回前 fsync，对齐 RocksDB WriteOptions.sync。
    opt->wal_sync_interval_us = 0;
    opt->wal_bytes_per_sync = 0;
    if (mode == Mode::kRecommended) return;

    opt->memtable_bytes = static_cast<size_t>(kMemtableBytes);
    opt->memtable_entries = 400000;
    opt->use_bloom = true;
    opt->bloom_bits_per_key = kBloomBits;
    opt->level0_trigger = kL0Trigger;
    opt->max_levels = 7;
    opt->block_size = kBlockSize;
    opt->block_restart_interval = static_cast<size_t>(kRestart);
    opt->block_cache_capacity = static_cast<size_t>(kCacheBytes);
    opt->block_cache_shard_bits = kCacheShardBits;
    opt->use_mmap_reads = false;
    opt->use_direct_io_reads = false;
    opt->max_file_size = static_cast<size_t>(kSstBytes);
    opt->max_bytes_for_level_base = static_cast<size_t>(kL1Bytes);
    opt->max_bytes_for_level_multiplier = kLevelMultiplier;
    opt->immutable_slowdown_threshold = 0;
    opt->immutable_stop_threshold = static_cast<size_t>(kMaxWriteBuffers);
    opt->compression = lsm::CompressionType::kNone;
    opt->use_bottommost_compression = false;
    opt->flush_threads = 1;
    opt->compaction_threads = CompactThreads(p);
    opt->max_parallel_compactions = CompactThreads(p);
    opt->subcompaction_threads = 1;
    opt->compaction_style = lsm::CompactionStyle::kLeveled;
}

static void ConfigureRocks(rocksdb::Options* opt, const Params& p, Mode mode) {
    opt->create_if_missing = true;
    opt->info_log_level = rocksdb::WARN_LEVEL;
    opt->max_open_files = -1;
    if (mode == Mode::kRecommended) {
        const int hw = static_cast<int>(std::thread::hardware_concurrency());
        opt->IncreaseParallelism(std::max(2, hw));
        opt->OptimizeLevelStyleCompaction(kRecommendedMemBudget);
    } else {
        opt->write_buffer_size = static_cast<size_t>(kMemtableBytes);
        opt->max_write_buffer_number = kMaxWriteBuffers;
        opt->min_write_buffer_number_to_merge = 1;
        opt->level0_file_num_compaction_trigger = kL0Trigger;
        opt->level0_slowdown_writes_trigger = L0StopFiles() - 1;
        opt->level0_stop_writes_trigger = L0StopFiles();
        opt->target_file_size_base = kSstBytes;
        opt->target_file_size_multiplier = 1;
        opt->max_bytes_for_level_base = kL1Bytes;
        opt->max_bytes_for_level_multiplier = kLevelMultiplier;
        opt->num_levels = 7;
        opt->max_background_jobs = 1 + CompactThreads(p);
        opt->max_background_flushes = 1;
        opt->max_background_compactions = CompactThreads(p);
        opt->max_subcompactions = 1;
        opt->compression = rocksdb::kNoCompression;
        opt->bottommost_compression = rocksdb::kDisableCompressionOption;
        opt->level_compaction_dynamic_level_bytes = false;
        opt->allow_mmap_reads = false;
        opt->allow_mmap_writes = false;
        opt->use_direct_reads = false;
        opt->use_direct_io_for_flush_and_compaction = false;
        opt->bytes_per_sync = 0;
        opt->wal_bytes_per_sync = 0;
    }

    rocksdb::BlockBasedTableOptions table;
    table.block_cache = rocksdb::NewLRUCache(kCacheBytes, kCacheShardBits, false, 0.0);
    table.filter_policy.reset(rocksdb::NewBloomFilterPolicy(kBloomBits));
    table.cache_index_and_filter_blocks = false;
    if (mode == Mode::kMatched) {
        table.block_size = kBlockSize;
        table.block_restart_interval = kRestart;
        table.checksum = rocksdb::kCRC32c;
    }
    opt->table_factory.reset(rocksdb::NewBlockBasedTableFactory(table));
}

static void PrintConfig(const Params& p, Mode mode) {
    std::printf("CONFIG %s  sync=%d  compaction_threads_arg=%d\n",
        ModeName(mode), static_cast<int>(p.sync_wal), p.compaction_threads);
    if (mode == Mode::kMatched) {
        std::printf("  both: memtable=%lluB x%d  l0_trigger=%d  sst=%lluB  L1=%lluB  x%.0f\n",
            static_cast<unsigned long long>(kMemtableBytes), kMaxWriteBuffers, kL0Trigger,
            static_cast<unsigned long long>(kSstBytes), static_cast<unsigned long long>(kL1Bytes),
            kLevelMultiplier);
        std::printf("  both: bloom=%d bit/key  cache=%lluB shard_bits=%d high_pri=0  block=%zu restart=%d\n",
            kBloomBits, static_cast<unsigned long long>(kCacheBytes), kCacheShardBits, kBlockSize, kRestart);
        std::printf("  both: compression=none  mmap=off  direct_io=off  checksum=crc32c  bg_jobs=%d (1 flush + %d compact)\n",
            1 + CompactThreads(p), CompactThreads(p));
        std::printf("  rocks L0 slowdown=%d stop=%d (default 20/36 would stall after one 64MiB flush of 2MiB files)\n",
            L0StopFiles() - 1, L0StopFiles());
        std::printf("  our slowdown=off (immutable_slowdown_threshold=0) stop_immutables=%d\n", kMaxWriteBuffers);
    } else {
        rocksdb::Options sample;
        const int hw = static_cast<int>(std::thread::hardware_concurrency());
        std::printf("  our: library defaults, mmap=%s, compression=none, wal budget sync forced off\n",
            "on");
        std::printf("  rocks: IncreaseParallelism(%d) + OptimizeLevelStyleCompaction(%lluB)\n",
            std::max(2, hw), static_cast<unsigned long long>(kRecommendedMemBudget));
        std::printf("  rocks: bloom=%d  cache=%lluB  compression=%s (library default)  mmap=off (RocksDB default)\n",
            kBloomBits, static_cast<unsigned long long>(kCacheBytes), CompressionName(sample.compression));
        std::printf("  recommended does NOT equalize SST size, compaction parallelism, mmap, or compression\n");
    }
    std::fflush(stdout);
}

static std::string OurShape(const lsm::Stats& st, const char* when, uint64_t logical,
    const char* maintenance_state) {
    const uint64_t physical = SumBytes(st.level_bytes);
    const double space = logical == 0 ? 0 : static_cast<double>(physical) / static_cast<double>(logical);
    const double wamp = st.user_write_bytes == 0 ? 0
        : static_cast<double>(st.flush_bytes + st.compaction_output_bytes) /
              static_cast<double>(st.user_write_bytes);
    const uint64_t cache_total = st.block_cache_hits + st.block_cache_misses;
    const double hit = cache_total == 0 ? 0 : 100.0 * static_cast<double>(st.block_cache_hits) / static_cast<double>(cache_total);
    char buf[640];
    std::snprintf(buf, sizeof(buf),
        "[our %s] files=%s space_amp=%.2f wamp=%.2f stops=%llu slowdowns=%llu pending=%lluB cache_hit=%.1f%% stats_consistency=weakly_consistent maintenance=%s",
        when, LevelList(st.level_files, st.level_bytes).c_str(), space, wamp,
        static_cast<unsigned long long>(st.write_stops),
        static_cast<unsigned long long>(st.write_slowdowns),
        static_cast<unsigned long long>(st.pending_compaction_bytes), hit, maintenance_state);
    return buf;
}

static std::string RocksShape(rocksdb::DB* db, const char* when, uint64_t logical) {
    std::string files;
    for (int level = 0; level < 7; ++level) {
        // num-files-at-level is a string property, not an int property.
        std::string val;
        const std::string name = rocksdb::DB::Properties::kNumFilesAtLevelPrefix + std::to_string(level);
        if (!db->GetProperty(name, &val)) continue;
        const unsigned long long n = std::strtoull(val.c_str(), nullptr, 10);
        if (n == 0) continue;
        if (!files.empty()) files += ' ';
        char b[32];
        std::snprintf(b, sizeof(b), "L%d:%llu", level, n);
        files += b;
    }
    if (files.empty()) files = "(empty)";
    uint64_t live = 0, pending = 0, running = 0;
    db->GetIntProperty(rocksdb::DB::Properties::kLiveSstFilesSize, &live);
    db->GetIntProperty(rocksdb::DB::Properties::kEstimatePendingCompactionBytes, &pending);
    db->GetIntProperty(rocksdb::DB::Properties::kNumRunningCompactions, &running);
    const double space = logical == 0 ? 0 : static_cast<double>(live) / static_cast<double>(logical);
    std::string dbstats;
    db->GetProperty(rocksdb::DB::Properties::kDBStats, &dbstats);
    const std::string stall = PropLine(dbstats, "Cumulative stall");
    char buf[640];
    std::snprintf(buf, sizeof(buf),
        "[rocks %s] files=%s live_sst=%lluB space_amp=%.2f pending=%lluB running_compact=%llu%s%s",
        when, files.c_str(), static_cast<unsigned long long>(live), space,
        static_cast<unsigned long long>(pending), static_cast<unsigned long long>(running),
        stall.empty() ? "" : " ", stall.c_str());
    return buf;
}

static bool WaitRocksQuiet(rocksdb::DB* db, std::string* err) {
    const auto t0 = Clock::now();
    auto quiet_since = t0;
    bool seen_busy = false;
    while (true) {
        uint64_t running = 0, pending = 0, comp_pending = 0, flushes = 0;
        db->GetIntProperty(rocksdb::DB::Properties::kNumRunningCompactions, &running);
        db->GetIntProperty(rocksdb::DB::Properties::kEstimatePendingCompactionBytes, &pending);
        db->GetIntProperty(rocksdb::DB::Properties::kCompactionPending, &comp_pending);
        db->GetIntProperty("rocksdb.num-running-flushes", &flushes);
        const bool busy = running > 0 || pending > 0 || comp_pending > 0 || flushes > 0;
        if (busy) {
            seen_busy = true;
            quiet_since = Clock::now();
        } else if (seen_busy && SecsSince(quiet_since) >= 0.05) {
            return true;
        } else if (!seen_busy && SecsSince(t0) >= 0.20) {
            return true;
        }
        if (SecsSince(t0) > 1800) {
            *err = "RocksDB compaction did not drain within 1800s";
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

static EngineResult BenchOur(const Params& p, Mode mode, const Prepared& w, const std::filesystem::path& path) {
    EngineResult r;
    std::string err;
    if (!Cleanup(path, &err)) {
        r.error = std::move(err);
        return r;
    }
    lsm::Options opt;
    ConfigureOur(&opt, p, mode, path.string());
    std::unique_ptr<lsm::DB> db;
    try {
        db = std::make_unique<lsm::DB>(opt);
    } catch (const std::exception& e) {
        r.error = std::string("open: ") + e.what();
        return r;
    }

    ErrorSink sink;
    const int n = p.keys_per_thread;
    const uint64_t logical = static_cast<uint64_t>(p.threads) * static_cast<uint64_t>(n) *
        (w.keys[0][0].size() + w.fill.size());

    r.write = RunParallel(p.threads, n, [&](int t, int i) {
        const auto st = db->Put(w.keys[static_cast<size_t>(t)][static_cast<size_t>(i)], w.fill);
        if (!st.ok()) { sink.note("put " + st.ToString()); return false; }
        return true;
    });
    r.shape_after_write = OurShape(db->GetStats(), "after-write", logical,
        "unconfirmed");

    r.read_live = RunParallel(p.threads, n, [&](int t, int i) {
        const uint32_t ki = w.read_idx[static_cast<size_t>(t)][static_cast<size_t>(i)];
        std::string v;
        const auto st = db->Get(w.keys[static_cast<size_t>(t)][ki], &v);
        if (!st.ok() || v != w.fill) {
            sink.note(st.ok() ? "get value mismatch" : "get " + st.ToString());
            return false;
        }
        return true;
    });

    {
        const auto t0 = Clock::now();
        auto st = db->Flush();
        if (!st.ok()) sink.note("flush " + st.ToString());
        else {
            st = db->Compact();
            if (!st.ok()) sink.note("compact " + st.ToString());
        }
        lsm::Stats settled;
        if (sink.get().empty() &&
            !bench::WaitForMaintenanceIdle(*db, "bench_ab after-settle", &settled)) {
            sink.note("our maintenance did not quiesce after Flush/Compact");
        }
        // settle_s 包含 Flush/Compact 调用及后台维护真正排空的时间。
        r.settle_s = SecsSince(t0);
        if (!sink.get().empty()) {
            r.error = sink.get();
            db.reset();
            std::error_code cleanup_ec;
            std::filesystem::remove_all(path, cleanup_ec);
            return r;
        }
        r.shape_after_settle = OurShape(settled, "after-settle", logical, "idle");
    }

    r.read_settled = RunParallel(p.threads, n, [&](int t, int i) {
        const uint32_t ki = w.read_idx[static_cast<size_t>(t)][static_cast<size_t>(i)];
        std::string v;
        const auto st = db->Get(w.keys[static_cast<size_t>(t)][ki], &v);
        if (!st.ok() || v != w.fill) {
            sink.note(st.ok() ? "settled get value mismatch" : "settled get " + st.ToString());
            return false;
        }
        return true;
    });

    r.overwrite = RunParallel(p.threads, n, [&](int t, int i) {
        const auto st = db->Put(w.keys[static_cast<size_t>(t)][static_cast<size_t>(i)], w.overwritten);
        if (!st.ok()) { sink.note("overwrite " + st.ToString()); return false; }
        return true;
    });

    r.mixed = RunParallel(p.threads, n, [&](int t, int i) {
        if ((i & 1) == 0) {
            const auto st = db->Put(w.mixed_keys[static_cast<size_t>(t)][static_cast<size_t>(i)], w.mixed_value);
            if (!st.ok()) { sink.note("mixed put " + st.ToString()); return false; }
            return true;
        }
        const uint32_t ki = w.read_idx[static_cast<size_t>(t)][static_cast<size_t>(i)];
        std::string v;
        const auto st = db->Get(w.keys[static_cast<size_t>(t)][ki], &v);
        if (!st.ok() || v != w.overwritten) {
            sink.note(st.ok() ? "mixed get value mismatch" : "mixed get " + st.ToString());
            return false;
        }
        return true;
    }, true);
    r.shape_final = OurShape(db->GetStats(), "final", logical,
        "unconfirmed");

    const uint64_t op_errors = r.write.errors + r.read_live.errors + r.read_settled.errors +
        r.overwrite.errors + r.mixed.errors;
    r.error = sink.get();
    r.ok = r.error.empty() && op_errors == 0;
    db.reset();
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    return r;
}

static EngineResult BenchRocks(const Params& p, Mode mode, const Prepared& w, const std::filesystem::path& path) {
    EngineResult r;
    std::string err;
    if (!Cleanup(path, &err)) {
        r.error = std::move(err);
        return r;
    }
    rocksdb::Options opt;
    ConfigureRocks(&opt, p, mode);
    rocksdb::WriteOptions wo;
    wo.sync = p.sync_wal;
    rocksdb::ReadOptions ro;
    ro.verify_checksums = true;

    auto open_at = [&](rocksdb::Options options, std::unique_ptr<rocksdb::DB>* out) -> rocksdb::Status {
        rocksdb::DB* raw = nullptr;
        rocksdb::Status st = rocksdb::DB::Open(options, path.string(), &raw);
        if (st.ok()) out->reset(raw);
        else delete raw;
        return st;
    };

    std::unique_ptr<rocksdb::DB> db;
    rocksdb::Status st = open_at(opt, &db);
    if (!st.ok() && mode == Mode::kRecommended && opt.compression != rocksdb::kNoCompression) {
        std::fprintf(stderr, "RocksDB open failed (%s); retry recommended with compression=none\n",
            st.ToString().c_str());
        std::filesystem::remove_all(path);
        opt.compression = rocksdb::kNoCompression;
        opt.bottommost_compression = rocksdb::kNoCompression;
        st = open_at(opt, &db);
    }
    if (!st.ok()) {
        r.error = "open: " + st.ToString();
        return r;
    }

    ErrorSink sink;
    const int n = p.keys_per_thread;
    const uint64_t logical = static_cast<uint64_t>(p.threads) * static_cast<uint64_t>(n) *
        (w.keys[0][0].size() + w.fill.size());

    r.write = RunParallel(p.threads, n, [&](int t, int i) {
        const auto& key = w.keys[static_cast<size_t>(t)][static_cast<size_t>(i)];
        const auto s = db->Put(wo, key, w.fill);
        if (!s.ok()) { sink.note("put " + s.ToString()); return false; }
        return true;
    });
    r.shape_after_write = RocksShape(db.get(), "after-write", logical);

    r.read_live = RunParallel(p.threads, n, [&](int t, int i) {
        const uint32_t ki = w.read_idx[static_cast<size_t>(t)][static_cast<size_t>(i)];
        const auto& key = w.keys[static_cast<size_t>(t)][ki];
        std::string v;
        const auto s = db->Get(ro, key, &v);
        if (!s.ok() || v != w.fill) {
            sink.note(s.ok() ? "get value mismatch" : "get " + s.ToString());
            return false;
        }
        return true;
    });

    {
        const auto t0 = Clock::now();
        rocksdb::FlushOptions fo;
        fo.wait = true;
        fo.allow_write_stall = true;
        st = db->Flush(fo);
        if (!st.ok()) sink.note("flush " + st.ToString());
        else if (!WaitRocksQuiet(db.get(), &err)) sink.note(err);
        r.settle_s = SecsSince(t0);
    }
    r.shape_after_settle = RocksShape(db.get(), "after-settle", logical);

    r.read_settled = RunParallel(p.threads, n, [&](int t, int i) {
        const uint32_t ki = w.read_idx[static_cast<size_t>(t)][static_cast<size_t>(i)];
        const auto& key = w.keys[static_cast<size_t>(t)][ki];
        std::string v;
        const auto s = db->Get(ro, key, &v);
        if (!s.ok() || v != w.fill) {
            sink.note(s.ok() ? "settled get value mismatch" : "settled get " + s.ToString());
            return false;
        }
        return true;
    });

    r.overwrite = RunParallel(p.threads, n, [&](int t, int i) {
        const auto& key = w.keys[static_cast<size_t>(t)][static_cast<size_t>(i)];
        const auto s = db->Put(wo, key, w.overwritten);
        if (!s.ok()) { sink.note("overwrite " + s.ToString()); return false; }
        return true;
    });

    r.mixed = RunParallel(p.threads, n, [&](int t, int i) {
        if ((i & 1) == 0) {
            const auto& key = w.mixed_keys[static_cast<size_t>(t)][static_cast<size_t>(i)];
            const auto s = db->Put(wo, key, w.mixed_value);
            if (!s.ok()) { sink.note("mixed put " + s.ToString()); return false; }
            return true;
        }
        const uint32_t ki = w.read_idx[static_cast<size_t>(t)][static_cast<size_t>(i)];
        const auto& key = w.keys[static_cast<size_t>(t)][ki];
        std::string v;
        const auto s = db->Get(ro, key, &v);
        if (!s.ok() || v != w.overwritten) {
            sink.note(s.ok() ? "mixed get value mismatch" : "mixed get " + s.ToString());
            return false;
        }
        return true;
    }, true);
    r.shape_final = RocksShape(db.get(), "final", logical);

    const uint64_t op_errors = r.write.errors + r.read_live.errors + r.read_settled.errors +
        r.overwrite.errors + r.mixed.errors;
    r.error = sink.get();
    r.ok = r.error.empty() && op_errors == 0;
    db.reset();
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    return r;
}

static void PrintPhase(const char* name, const PhaseResult& o, const PhaseResult& b) {
    const std::string ratio = b.ops > 0.0 ? std::to_string(o.ops / b.ops) : "unavailable";
    std::printf("  %-12s our %10.0f ops/s p50=%5lluns p99=%5lluns   rocks %10.0f ops/s p50=%5lluns p99=%5lluns   ratio %s\n",
        name, o.ops, static_cast<unsigned long long>(o.p50), static_cast<unsigned long long>(o.p99),
        b.ops, static_cast<unsigned long long>(b.p50), static_cast<unsigned long long>(b.p99), ratio.c_str());
}

static int RunMode(const Params& p, Mode mode, const Prepared& w) {
    PrintConfig(p, mode);
    const double logical_mb = static_cast<double>(p.threads) * static_cast<double>(p.keys_per_thread) *
        static_cast<double>(w.keys[0][0].size() + w.fill.size()) / (1024.0 * 1024.0);
    std::printf("PAYLOAD one copy of the keyspace is %.2f MiB user key+value. If that fits in RAM, this is not a disk benchmark.\n",
        logical_mb);

    std::vector<EngineResult> ours, rocks;
    int failed = 0;
    for (int round = 0; round < p.rounds; ++round) {
        const bool our_first = (round % 2) == 0;
        std::printf("--- %s round %d/%d  first=%s ---\n", ModeName(mode), round + 1, p.rounds,
            our_first ? "our" : "rocks");
        std::fflush(stdout);
        const auto base = std::filesystem::path(p.root_dir) / ModeName(mode) / ("r" + std::to_string(round));
        EngineResult our, rdb;
        auto run_our = [&] {
            our = BenchOur(p, mode, w, base / "our");
        };
        auto run_rocks = [&] {
            rdb = BenchRocks(p, mode, w, base / "rocks");
        };
        if (our_first) { run_our(); run_rocks(); }
        else { run_rocks(); run_our(); }

        const char* tag_our = our.ok ? "ok" : "FAIL";
        const char* tag_rocks = rdb.ok ? "ok" : "FAIL";
        std::printf("  our[%s] write=%.0f read_live=%.0f settle=%.3fs read_settled=%.0f overwrite=%.0f mixed=%.0f\n",
            tag_our, our.write.ops, our.read_live.ops, our.settle_s, our.read_settled.ops, our.overwrite.ops, our.mixed.ops);
        std::printf("  rocks[%s] write=%.0f read_live=%.0f settle=%.3fs read_settled=%.0f overwrite=%.0f mixed=%.0f\n",
            tag_rocks, rdb.write.ops, rdb.read_live.ops, rdb.settle_s, rdb.read_settled.ops, rdb.overwrite.ops, rdb.mixed.ops);
        if (!our.ok) std::printf("  our error: %s\n", our.error.c_str());
        if (!rdb.ok) std::printf("  rocks error: %s\n", rdb.error.c_str());
        std::printf("  %s\n  %s\n  %s\n  %s\n  %s\n  %s\n",
            our.shape_after_write.c_str(), rdb.shape_after_write.c_str(),
            our.shape_after_settle.c_str(), rdb.shape_after_settle.c_str(),
            our.shape_final.c_str(), rdb.shape_final.c_str());
        std::fflush(stdout);
        if (!our.ok || !rdb.ok) ++failed;
        ours.push_back(std::move(our));
        rocks.push_back(std::move(rdb));
    }

    std::vector<double> ow, ol, os, oo, om, rw, rl, rs, ro, rm, oset, rset;
    std::vector<uint64_t> ow50, ol50, os50, oo50, om50, rw50, rl50, rs50, ro50, rm50;
    std::vector<uint64_t> ow99, ol99, os99, oo99, om99, rw99, rl99, rs99, ro99, rm99;
    int used = 0;
    for (int i = 0; i < p.rounds; ++i) {
        if (!ours[static_cast<size_t>(i)].ok || !rocks[static_cast<size_t>(i)].ok) continue;
        ++used;
        const auto& a = ours[static_cast<size_t>(i)];
        const auto& b = rocks[static_cast<size_t>(i)];
        ow.push_back(a.write.ops); ol.push_back(a.read_live.ops); os.push_back(a.read_settled.ops);
        oo.push_back(a.overwrite.ops); om.push_back(a.mixed.ops); oset.push_back(a.settle_s);
        rw.push_back(b.write.ops); rl.push_back(b.read_live.ops); rs.push_back(b.read_settled.ops);
        ro.push_back(b.overwrite.ops); rm.push_back(b.mixed.ops); rset.push_back(b.settle_s);
        ow50.push_back(a.write.p50); ol50.push_back(a.read_live.p50); os50.push_back(a.read_settled.p50);
        oo50.push_back(a.overwrite.p50); om50.push_back(a.mixed.p50);
        rw50.push_back(b.write.p50); rl50.push_back(b.read_live.p50); rs50.push_back(b.read_settled.p50);
        ro50.push_back(b.overwrite.p50); rm50.push_back(b.mixed.p50);
        ow99.push_back(a.write.p99); ol99.push_back(a.read_live.p99); os99.push_back(a.read_settled.p99);
        oo99.push_back(a.overwrite.p99); om99.push_back(a.mixed.p99);
        rw99.push_back(b.write.p99); rl99.push_back(b.read_live.p99); rs99.push_back(b.read_settled.p99);
        ro99.push_back(b.overwrite.p99); rm99.push_back(b.mixed.p99);
    }
    std::printf("\n=== %s median of %d good round(s), %d failed ===\n", ModeName(mode), used, failed);
    if (used == 0) {
        std::printf("no round had both engines correct; ratios suppressed\n");
        return 1;
    }
    PhaseResult mw{Median(ow), MedianU64(ow50), MedianU64(ow99), 0};
    PhaseResult ml{Median(ol), MedianU64(ol50), MedianU64(ol99), 0};
    PhaseResult ms{Median(os), MedianU64(os50), MedianU64(os99), 0};
    PhaseResult mo{Median(oo), MedianU64(oo50), MedianU64(oo99), 0};
    PhaseResult mm{Median(om), MedianU64(om50), MedianU64(om99), 0};
    PhaseResult nw{Median(rw), MedianU64(rw50), MedianU64(rw99), 0};
    PhaseResult nl{Median(rl), MedianU64(rl50), MedianU64(rl99), 0};
    PhaseResult ns{Median(rs), MedianU64(rs50), MedianU64(rs99), 0};
    PhaseResult no{Median(ro), MedianU64(ro50), MedianU64(ro99), 0};
    PhaseResult nm{Median(rm), MedianU64(rm50), MedianU64(rm99), 0};
    PrintPhase("write", mw, nw);
    PrintPhase("read-live", ml, nl);
    PrintPhase("read-settled", ms, ns);
    PrintPhase("overwrite", mo, no);
    PrintPhase("mixed", mm, nm);
    std::printf("  settle_s     our %8.3f   rocks %8.3f   (not a throughput; time to flush and drain compaction)\n",
        Median(oset), Median(rset));
    std::printf("ratio = our/rocks. >1 means our library did more ops/s. p99 is of 1/%d samples, nanosecond resolution.\n\n",
        kSampleInterval);
    std::fflush(stdout);
    return failed == 0 ? 0 : 1;
}

static void Usage() {
    std::fprintf(stderr,
        "usage: lsm_bench_ab [threads=8] [keys_per_thread=200000] [value_size=64] [sync=0] [rounds=5]\n"
        "                    [compaction_threads=-1] [root_dir] [mode=matched|recommended|both]\n"
        "mode may appear anywhere. compaction_threads is matched-mode only and applies to both engines.\n");
}

}  // namespace

int main(int argc, char** argv) {
    Params p;
    bool mode_set = false;
    bool both = false;
    std::vector<std::string> positional;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "-h" || a == "--help") { Usage(); return 0; }
        if (a == "matched" || a == "recommended" || a == "both") {
            if (mode_set) { Usage(); return 2; }
            mode_set = true;
            both = a == "both";
            if (a == "recommended") p.mode = Mode::kRecommended;
            continue;
        }
        positional.push_back(a);
    }
    if (positional.size() > 7) { Usage(); return 2; }
    if (positional.size() > 0 && !ParseInt(positional[0], &p.threads)) { Usage(); return 2; }
    if (positional.size() > 1 && !ParseInt(positional[1], &p.keys_per_thread)) { Usage(); return 2; }
    if (positional.size() > 2 && !ParseInt(positional[2], &p.value_size)) { Usage(); return 2; }
    if (positional.size() > 3) {
        int sync = 0;
        if (!ParseInt(positional[3], &sync)) { Usage(); return 2; }
        p.sync_wal = sync != 0;
    }
    if (positional.size() > 4 && !ParseInt(positional[4], &p.rounds)) { Usage(); return 2; }
    if (positional.size() > 5) {
        int compact = 0;
        if (ParseInt(positional[5], &compact)) p.compaction_threads = compact;
        else p.root_dir = positional[5];
    }
    if (positional.size() > 6) p.root_dir = positional[6];
    if (p.threads < 1 || p.threads > 256 || p.keys_per_thread < 1 || p.value_size < 0 || p.rounds < 1 || p.rounds > 100) {
        Usage();
        return 2;
    }
    if (p.compaction_threads == 0) p.compaction_threads = -1;
    if (p.root_dir.empty()) p.root_dir = (std::filesystem::temp_directory_path() / "lsm_bench_ab").string();
    // 每次运行在用户指定父目录下独占创建子目录；后续清理只可能触及本次运行数据。
    std::filesystem::path run_root;
    std::error_code run_root_error;
    if (!bench::CreateUniqueDirectory(p.root_dir, "run", &run_root, &run_root_error)) {
        std::fprintf(stderr, "cannot exclusively create A/B run root: %s\\n",
            run_root_error.message().c_str());
        return 2;
    }
    bench::ScopedDirectoryCleanup run_root_cleanup(run_root);
    p.root_dir = run_root.string();

    const unsigned long long payload = static_cast<unsigned long long>(p.threads) *
        static_cast<unsigned long long>(p.keys_per_thread) *
        static_cast<unsigned long long>(18 + p.value_size);
    std::printf("=== A/B our LSM vs RocksDB %d.%d.%d ===\n", ROCKSDB_MAJOR, ROCKSDB_MINOR, ROCKSDB_PATCH);
    std::printf("threads=%d keys/thread=%d value=%dB sync=%d rounds=%d mode=%s root=%s\n",
        p.threads, p.keys_per_thread, p.value_size, static_cast<int>(p.sync_wal), p.rounds,
        both ? "both" : ModeName(p.mode), p.root_dir.c_str());
    std::printf("rough user payload per fill ~= %llu bytes. Latency samples 1 op in %d. Failed reads/writes drop the round.\n",
        payload, kSampleInterval);
    std::fflush(stdout);

    Prepared w;
    try {
        w = Prepare(p);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "prepare keys: %s\n", e.what());
        return 2;
    }

    int rc = 0;
    if (both) {
        rc |= RunMode(p, Mode::kMatched, w);
        rc |= RunMode(p, Mode::kRecommended, w);
    } else {
        rc = RunMode(p, p.mode, w);
    }
    return rc == 0 ? 0 : 1;
}
