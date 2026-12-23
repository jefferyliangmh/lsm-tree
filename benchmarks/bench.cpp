// ============================================================================
// 文件: benchmarks/bench.cpp
// 模块: 单线程端到端基准（lsm_bench）
// 职责: 以单线程口径测量 LSM 引擎的写、命中读、未命中读、混合读写吞吐与延迟，
//       并在重启后全量校验数据，作为所有性能改动的基线参照。
//
// 设计要点:
//   - 命令行: lsm_bench [键数=500000] [读次数=键数] [sync_wal:0|1=0] [db-root=临时目录] [batch-size=1]
//   - sync_wal=false：不逐批 fsync。
//   - sync_wal=true 且未设置 LSM_WAL_SYNC_INTERVAL_US：每批返回前落盘。
//     单线程上限约为 batch_size / 一次 fsync 延迟。
//   - LSM_WAL_SYNC_INTERVAL_US=10000：后台大约每 10ms 刷一次盘，写者不等待。
//     进程崩溃不丢已返回的写；掉电最多丢掉这 10ms。关闭时会强制刷完。
//   - LSM_WAL_BYTES_PER_SYNC 可按未刷字节数再触发一次后台刷盘。
//   - batch_size=1 走逐条 Put（与历史基线一致）；>1 走 WriteBatch 批量提交（P1-8），
//     把 N 条记录摊成一次 WAL append（sync=1 时一次 fsync）。
//   - 延迟采样：每 64 次操作取 1 个样本（1/64 抽样），把时钟调用的测量开销
//     摊薄到可忽略，报告 min/p50/p95/p99/max（纳秒）。
//   - LSM_HEAP_MERGE 可覆盖阶段 4.1 堆归并做 A/B（=0 关、非 0 开）；默认随引擎开。
// 性能相关: 输出 ops/s 与分位延迟，是验收报告（sync=0、Release、多轮取中位）的数据来源。
// 注意事项: 数据库目录带时间戳唯一命名并在退出时清理；读阶段逐条校验值，
//           任何不一致立即失败退出（基准同时是正确性回归）。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <random>
#include <string>
#include <utility>
#include <vector>
#include "lsm/db.h"
#include "lsm/write_batch.h"

// 单调时钟：不受系统时间调整影响，适合测耗时。
using Clock = std::chrono::steady_clock;

// 功能: 返回自 t0 起经过的秒数（double，用于吞吐计算）。
static double SecsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

// 功能: 严格解析十进制整数并做闭区间 [minimum, maximum] 校验。
// 参数: text=待解析字符串; minimum/maximum=允许范围; value=输出。
// 返回: 解析成功且在范围内返回 true；否则不改动 *value。
static bool ParseInt(const char* text, int minimum, int maximum, int* value) {
    // 空指针防御：任一入参缺失直接判失败。
    if (!text || !value) return false;
    const char* end = text;
    // 循环: 找字符串结尾，from_chars 需要 [begin, end) 区间。
    while (*end != '\0') ++end;
    int parsed = 0;
    const auto result = std::from_chars(text, end, parsed);
    // 拒绝三种情况：非法数字、有残余字符（必须整串消费）、越界。
    if (result.ec != std::errc{} || result.ptr != end ||
        parsed < minimum || parsed > maximum) return false;
    *value = parsed;
    return true;
}

// 功能: 解析正整数（1..INT_MAX），用于键数/读次数/批大小参数。
static bool ParsePositiveInt(const char* text, int* value) {
    return ParseInt(text, 1, (std::numeric_limits<int>::max)(), value);
}

// 功能: 打印一个阶段的延迟分位报告（单位纳秒）。
// 原理: 样本按值传参（调用处 std::move 进来），排序后按最近下标取分位，
//       不做插值——样本量约 ops/64，足够刻画分布形状。
// 参数: phase=阶段名（WRITE/READ-H/READ-M/MIXED）; samples=延迟样本(µs)。
static void PrintLatency(const char* phase, std::vector<uint64_t> samples) {
    // 无样本（操作数为 0）时只提示，不越界访问。
    if (samples.empty()) {
        std::printf("[%s-LAT] no samples\n", phase);
        return;
    }
    std::sort(samples.begin(), samples.end());
    // nearest-rank 分位：rank=ceil(p*N)，index=rank-1，避免低估尾延迟。
    const auto at = [&samples](double percentile) {
        const size_t rank = std::max<size_t>(1, static_cast<size_t>(
            std::ceil(percentile * static_cast<double>(samples.size()))));
        return samples[std::min(samples.size() - 1, rank - 1)];
    };
    std::printf("[%s-LAT] sampled=%zu min=%llu ns p50=%llu ns p95=%llu ns "
        "p99=%llu ns max=%llu ns\n", phase, samples.size(),
        (unsigned long long)samples.front(), (unsigned long long)at(0.50),
        (unsigned long long)at(0.95), (unsigned long long)at(0.99),
        (unsigned long long)samples.back());
}

// RAII 目录清理器：main 任意 return 路径（含失败提前退出）都会删除基准目录，
// 避免残留数据库文件占满磁盘。清理失败仅告警，不改变退出码。
struct TempDirCleanup {
    std::filesystem::path path;  // 待清理的数据库目录
    ~TempDirCleanup() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
        if (ec) std::fprintf(stderr, "benchmark cleanup failed: %s\n", ec.message().c_str());
    }
};

// 功能: 基准入口。依次执行 写入 → 命中读 → 未命中读 → 混合读写 → 重启校验。
// 参数: argv[1]=键数 argv[2]=每阶段读次数 argv[3]=sync_wal(0|1)
//       argv[4]=数据库根目录 argv[5]=WriteBatch 批大小。
// 返回: 0=全部通过；1=数据/操作校验失败；2=参数或目录错误。
int main(int argc, char** argv) {
    // 关闭 stdout 缓冲：长基准可实时观察进度，异常退出时不丢输出。
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    int num_keys = 500000;    // 默认 50 万键：历史基线口径（验收报告同口径）
    int num_reads = 0;        // 0 = 未指定，下面回落为 num_keys
    int sync_wal_arg = 0;     // 默认 0：不逐批 fsync，测软件路径吞吐（基准口径）
    int batch_size = 1;   // 1 = 逐条 Put（基线口径）；>1 = WriteBatch 批量提交
    // 参数校验：任一参数非法或个数超限即打印用法退出（返回 2）。
    if (argc > 6 || (argc > 1 && !ParsePositiveInt(argv[1], &num_keys)) ||
        (argc > 2 && !ParsePositiveInt(argv[2], &num_reads)) ||
        (argc > 3 && !ParseInt(argv[3], 0, 1, &sync_wal_arg)) ||
        (argc > 5 && !ParsePositiveInt(argv[5], &batch_size))) {
        std::fprintf(stderr, "usage: lsm_bench [positive-key-count] [positive-read-count] [sync-wal: 0|1] [db-root] [batch-size>=1]\n");
        return 2;
    }
    // 读次数缺省与键数一致，保证各阶段工作量同量级、结果可横向比较。
    if (num_reads == 0) num_reads = num_keys;

    // db-root 可显式指定；只在其下独占创建本次运行目录，绝不清理碰撞路径。
    const std::filesystem::path db_root = argc > 4
        ? std::filesystem::path(argv[4])
        : std::filesystem::temp_directory_path();
    std::error_code cleanup_error;
    std::filesystem::path path;
    if (!bench::CreateUniqueDirectory(db_root, "lsm_bench_db", &path, &cleanup_error)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n",
            cleanup_error.message().c_str());
        return 2;
    }
    TempDirCleanup cleanup{ path };

    // 基准专用选项覆盖（与 include/lsm/options.h 的库默认值刻意不同）：
    // 目的是让 50 万键的工作集触发足够多的 flush/compaction/缓存行为，
    // 而不是把所有数据留在单个 memtable 里测了个寂寞。
    lsm::Options opt;
    opt.db_path = path.string();
    opt.sync_wal = sync_wal_arg != 0;
    if (const char* interval = std::getenv("LSM_WAL_SYNC_INTERVAL_US"))
        opt.wal_sync_interval_us = static_cast<uint32_t>(std::strtoul(interval, nullptr, 10));
    if (const char* bytes = std::getenv("LSM_WAL_BYTES_PER_SYNC"))
        opt.wal_bytes_per_sync = static_cast<size_t>(std::strtoull(bytes, nullptr, 10));
    opt.level0_trigger = 4;                    // 与默认一致：L0 达 4 个文件触发 compaction

    // memtable 用库默认 64MiB/400000 条。需要更密的轮转时经
    // LSM_MEMTABLE_BYTES/LSM_MEMTABLE_ENTRIES 显式注入。

    opt.max_file_size = 16ull * 1024 * 1024;   // 默认 2MiB；放大到 16MiB，减少碎文件、贴近生产 SST 尺寸
    opt.max_bytes_for_level_base = 256ull * 1024 * 1024;  // 默认 64MiB；L1 容量 256MiB，容纳全部数据
    opt.block_cache_capacity = 512ull * 1024 * 1024;      // 默认 64MiB；512MiB 缓存装下整个工作集，
                                               // 命中读测内存路径而非磁盘随机读
    opt.block_cache_shard_bits = 8;            // 默认 4；2^8=256 个 LRU 分片，降低缓存锁争用
    opt.block_restart_interval = 8;            // 默认 16；更密的重启点加速块内二分（与对比库口径一致）

    // 阶段 4 堆归并开关：默认随引擎开启；LSM_HEAP_MERGE=0 可显式关做 A/B。
    // 注意本基准不接 ApplyP1Tuning（保持历史基线纯净），只认这一个环境变量。
    if (const char* hm = std::getenv("LSM_HEAP_MERGE"))
        opt.compaction_heap_merge = (std::atoi(hm) != 0);

    const int kNumKeys = num_keys;
    const int kReads = num_reads;
    const std::string base_value(100, 'x');    // 固定 100 字节值：口径统一，读校验直接比内容
    std::vector<std::string> mixed_keys;       // 记录混合阶段写入的键，供重启后校验
    std::printf("=== LSM-Tree end-to-end benchmark ===\n");
    std::printf("  CRC32C backend: %s; keys=%d; reads/phase=%d; sync_wal=%s; "
        "wal_sync_interval_us=%u; wal_bytes_per_sync=%zu; write_batch_size=%d; heap_merge=%s; "
        "latency sample interval=64 ops\n  DB root: %s\n",
        lsm::CRC32C::EffectiveBackendName().c_str(), kNumKeys, kReads,
        opt.sync_wal ? "true" : "false", opt.wal_sync_interval_us, opt.wal_bytes_per_sync,
        batch_size, opt.compaction_heap_merge ? "on" : "off", db_root.string().c_str());

    {
        // 作用域 1：写入与读写各阶段。离开作用域时 ~DB 落盘收尾，
        // 为后面的"重启校验"制造真实的关闭-重开边界。
        lsm::DB db(opt);
        std::vector<uint64_t> write_latency_ns;
        // 预留 1/64 抽样容量，避免 push_back 扩容干扰测量。
        write_latency_ns.reserve(static_cast<size_t>(kNumKeys / 64 + 1));
        auto t0 = Clock::now();
        // 分支: batch_size<=1 走逐条 Put 基线；否则走 WriteBatch 批量提交。
        if (batch_size <= 1) {
            // 基线口径：逐条 Put，与历史基线完全一致。
            // 循环: 顺序写 kNumKeys 个 key_i；每 5 万条打一次进度（stderr）。
            for (int i = 0; i < kNumKeys; ++i) {
                if (i > 0 && i % 50000 == 0)
                    std::fprintf(stderr, "[progress] %d/%d puts, %.1fs elapsed\n",
                        i, kNumKeys, SecsSince(t0));
                // 延迟抽样：仅每第 64 次操作读时钟，其余轮次用空时间点占位，
                // 把测量本身的时钟开销降到 1/64。
                const auto operation_start = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
                auto status = db.Put("key_" + std::to_string(i), base_value);
                // 写失败即终止：基准结果必须建立在全部写入成功的前提上。
                if (!status.ok()) {
                    std::fprintf(stderr, "Put failed at %d: %s\n", i, status.ToString().c_str());
                    return 1;
                }
                if (i % 64 == 0)
                    write_latency_ns.push_back(static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            Clock::now() - operation_start).count()));
            }
        } else {
            // 批量提交：每 batch_size 条记录攒一个 WriteBatch，一次 WAL append +
            // 一次 fsync（sync_wal=true 时），摊薄单条同步开销。
            lsm::WriteBatch batch;
            batch.entries.reserve(static_cast<size_t>(batch_size));
            size_t submitted_batches = 0;   // 已提交批数：延迟抽样按批计（每 64 批采 1 次）
            // 循环: 攒批。每轮把一条记录放进 batch；批满或最后一条时提交。
            for (int i = 0; i < kNumKeys; ++i) {
                if (i > 0 && i % 50000 == 0)
                    std::fprintf(stderr, "[progress] %d/%d puts, %.1fs elapsed\n",
                        i, kNumKeys, SecsSince(t0));
                batch.Put("key_" + std::to_string(i), base_value);
                const bool last = (i == kNumKeys - 1);
                // 分支: 批满 batch_size 条，或到达末尾（尾批不足也要提交，不丢数据）。
                if (batch.Count() >= static_cast<size_t>(batch_size) || last) {
                    // 批量口径下延迟按"批提交"抽样，而非按条——一次 db.Write
                    // 就是一次完整的 WAL append（+fsync）路径。
                    const bool sample = (submitted_batches % 64 == 0);
                    const auto operation_start = sample ? Clock::now() : Clock::time_point{};
                    auto status = db.Write(batch);
                    // 批提交失败同样立即终止，保证后续读校验有意义。
                    if (!status.ok()) {
                        std::fprintf(stderr, "Write(batch) failed at %d: %s\n",
                            i, status.ToString().c_str());
                        return 1;
                    }
                    if (sample)
                        write_latency_ns.push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                Clock::now() - operation_start).count()));
                    ++submitted_batches;
                    batch.Clear();   // 复用同一 batch 对象（保留容量），减少反复分配
                }
            }
        }
        // 写阶段计时包含一次显式 Flush：把残余 memtable 落成 SST，
        // 让读阶段面对确定的磁盘布局，且写吞吐口径含收尾 flush 成本。
        auto flush_status = db.Flush();
        if (!flush_status.ok()) {
            std::fprintf(stderr, "Flush failed: %s\n", flush_status.ToString().c_str());
            return 1;
        }
        double wt = SecsSince(t0);
        if (!(wt > 0.0) || !std::isfinite(wt)) { std::fprintf(stderr, "write measurement duration unavailable\n"); return 1; }
        // 吞吐计时在显式 Flush 返回处结束；随后等待后台维护排空，
        // 再取得稳定布局快照供读阶段与结构统计使用，不把后台等待计入写吞吐。
        lsm::Stats st;
        if (!bench::WaitForMaintenanceIdle(db, "lsm_bench after-write", &st))
            return 1;
        // 输出写吞吐与引擎内部计数（flush/compaction 次数、immutable 峰值、
        // 背压 slowdown/stop 次数），该状态为维护排空后的静止快照。
        std::printf("[WRITE] %d puts in %.3fs  =>  %.0f ops/s  batch=%d  "
                    "(flushes=%llu, compactions=%llu, immutable_peak=%zu, "
                    "slowdowns=%llu, stops=%llu)\n",
                    kNumKeys, wt, kNumKeys / wt, batch_size,
                    (unsigned long long)st.flushes,
                    (unsigned long long)st.compactions,
                    st.immutable_memtables_peak,
                    (unsigned long long)st.write_slowdowns,
                    (unsigned long long)st.write_stops);
        std::printf(" stats_consistency=weakly_consistent maintenance=idle\n");
        PrintLatency("WRITE", std::move(write_latency_ns));

        // 命中读阶段：固定种子 42 保证键序列可复现（跨运行/跨引擎可比）。
        std::mt19937_64 rng(42);
        std::vector<uint64_t> hit_latency_ns;
        hit_latency_ns.reserve(static_cast<size_t>(kReads / 64 + 1));
        t0 = Clock::now();
        int hits = 0;
        std::string v;
        // 循环: 随机读已写入的键；工作集小于 512MiB 缓存，测热缓存读路径
        //（memtable/SuperVersion → block cache → Bloom）。
        for (int i = 0; i < kReads; ++i) {
            const auto operation_start = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
            const std::string key = "key_" + std::to_string(rng() % kNumKeys);
            auto s = db.Get(key, &v);
            // 读到的值必须逐字节等于写入值：任何丢失/串值立即失败。
            if (!s.ok() || v != base_value) {
                std::fprintf(stderr, "hit-read verification failed for %s: %s\n",
                    key.c_str(), s.ToString().c_str());
                return 1;
            }
            ++hits;
            if (i % 64 == 0)
                hit_latency_ns.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        Clock::now() - operation_start).count()));
        }
        double rt = SecsSince(t0);
        if (!(rt > 0.0) || !std::isfinite(rt)) { std::fprintf(stderr, "hit-read measurement duration unavailable\n"); return 1; }
        std::printf("[READ-H] %d gets in %.3fs  =>  %.0f ops/s  (hits=%d)\n",
                    kReads, rt, kReads / rt, hits);
        PrintLatency("READ-H", std::move(hit_latency_ns));

        // 未命中读阶段：查询从未写入的 missing_i 键。
        // 意图: 检验 Bloom filter 拦截无效磁盘读的能力（读放大控制核心），
        // 期望绝大多数请求在 filter 层被拒绝，不触发数据块 I/O。
        std::vector<uint64_t> miss_latency_ns;
        miss_latency_ns.reserve(static_cast<size_t>(kReads / 64 + 1));
        t0 = Clock::now();
        // 循环: kReads 次必然未命中的查询，同样 1/64 延迟抽样。
        for (int i = 0; i < kReads; ++i) {
            const auto operation_start = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
            auto status = db.Get("missing_" + std::to_string(i), &v);
            // 唯一合法结果是 NotFound；返回 OK 意味着数据串键，其他状态是 I/O 错误。
            if (!status.IsNotFound()) {
                std::fprintf(stderr, "miss-read verification failed: %s\n",
                    status.ToString().c_str());
                return 1;
            }
            if (i % 64 == 0)
                miss_latency_ns.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        Clock::now() - operation_start).count()));
        }
        double mt = SecsSince(t0);
        if (!(mt > 0.0) || !std::isfinite(mt)) { std::fprintf(stderr, "miss-read measurement duration unavailable\n"); return 1; }
        std::printf("[READ-M] %d gets in %.3fs  =>  %.0f ops/s\n",
                    kReads, mt, kReads / mt);
        PrintLatency("READ-M", std::move(miss_latency_ns));

        // 混合阶段：写仍按 write_batch_size 成批提交。
        // sync_wal=true 且未开预算时，逐条 Put 约 25 万次 fsync，数分钟且无输出。
        std::fprintf(stderr, "[progress] mixed phase start, batch=%d\n", batch_size);
        rng.seed(7);
        std::vector<uint64_t> mixed_latency_ns;
        mixed_latency_ns.reserve(static_cast<size_t>(kReads / 64 + 1));
        int mixed_puts = 0, mixed_gets = 0;
        lsm::WriteBatch mixed_batch;
        mixed_batch.entries.reserve(static_cast<size_t>(std::max(1, batch_size)));
        std::vector<std::string> mixed_pending;
        mixed_pending.reserve(static_cast<size_t>(std::max(1, batch_size)));
        auto submit_mixed = [&](int op_index) -> bool {
            if (mixed_batch.Count() == 0) return true;
            const bool sample = (mixed_puts / std::max(1, batch_size)) % 64 == 0;
            const auto operation_start = sample ? Clock::now() : Clock::time_point{};
            auto status = db.Write(mixed_batch);
            if (!status.ok()) {
                std::fprintf(stderr, "mixed Write failed at %d: %s\n",
                    op_index, status.ToString().c_str());
                return false;
            }
            if (sample)
                mixed_latency_ns.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        Clock::now() - operation_start).count()));
            mixed_keys.insert(mixed_keys.end(), mixed_pending.begin(), mixed_pending.end());
            mixed_puts += static_cast<int>(mixed_pending.size());
            mixed_batch.Clear();
            mixed_pending.clear();
            return true;
        };
        t0 = Clock::now();
        for (int i = 0; i < kReads; ++i) {
            if (i > 0 && i % 50000 == 0)
                std::fprintf(stderr, "[progress] mixed %d/%d, %.1fs elapsed\n",
                    i, kReads, SecsSince(t0));
            if (rng() & 1) {
                std::string key = "mixed_" + std::to_string(i);
                mixed_batch.Put(key, "mixed-value");
                mixed_pending.push_back(std::move(key));
                if (mixed_batch.Count() >= static_cast<size_t>(batch_size) &&
                    !submit_mixed(i))
                    return 1;
            } else {
                const std::string key = "key_" + std::to_string(rng() % kNumKeys);
                auto status = db.Get(key, &v);
                if (!status.ok() || v != base_value) {
                    std::fprintf(stderr, "mixed Get verification failed: %s\n",
                        status.ToString().c_str());
                    return 1;
                }
                ++mixed_gets;
            }
        }
        if (!submit_mixed(kReads)) return 1;
        double xt = SecsSince(t0);
        if (!(xt > 0.0) || !std::isfinite(xt)) { std::fprintf(stderr, "mixed measurement duration unavailable\n"); return 1; }
        std::printf("[MIXED] %d ops in %.3fs  =>  %.0f ops/s (puts=%d gets=%d)\n",
                    kReads, xt, kReads / xt, mixed_puts, mixed_gets);
        PrintLatency("MIXED", std::move(mixed_latency_ns));
    }

    // 作用域 2：重启校验。上一个 DB 已析构关闭，这里重新打开同一目录，
    // 走 MANIFEST 回放 + WAL 恢复路径。守护不变量: 正常关闭后所有已写入
    // 键值必须完整可读（持久化 + 恢复正确性）。
    {
        auto t0 = Clock::now();
        lsm::DB db(opt);
        double open_time = SecsSince(t0);   // 恢复耗时：MANIFEST/WAL 回放成本
        if (!(open_time > 0.0) || !std::isfinite(open_time)) { std::fprintf(stderr, "recovery open measurement duration unavailable\n"); return 1; }
        const auto verify_start = Clock::now();
        std::string v;
        // 循环: 全量校验基线键（顺序读，覆盖所有 SST）。
        for (int i = 0; i < kNumKeys; ++i) {
            auto status = db.Get("key_" + std::to_string(i), &v);
            if (!status.ok() || v != base_value) {
                std::fprintf(stderr, "recovery verification failed for key_%d: %s\n",
                    i, status.ToString().c_str());
                return 1;
            }
        }
        // 循环: 校验混合阶段写入的键（部分可能仅在 WAL/末次 flush 中）。
        for (const auto& key : mixed_keys) {
            auto status = db.Get(key, &v);
            if (!status.ok() || v != "mixed-value") {
                std::fprintf(stderr, "recovery verification failed for %s: %s\n",
                    key.c_str(), status.ToString().c_str());
                return 1;
            }
        }
        const double verify_seconds = SecsSince(verify_start);
        if (!(verify_seconds > 0.0) || !std::isfinite(verify_seconds)) { std::fprintf(stderr, "recovery verify measurement duration unavailable\n"); return 1; }
        std::printf("[RECOV] open=%.4fs verify=%.3fs; verified %d base + %zu mixed keys\n",
            open_time, verify_seconds, kNumKeys, mixed_keys.size());
    }

    return 0;
}
