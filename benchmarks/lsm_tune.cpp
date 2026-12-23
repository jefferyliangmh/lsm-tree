// ============================================================================
// 文件: benchmarks/lsm_tune.cpp
// 模块: 本机自动调参工具（lsm_tune）
// 职责: 在新部署的机器上跑一系列小规模 benchmark，用分阶段坐标下降搜索
//       本机最佳 Options 组合，导出带实测依据的 JSON 推荐配置文件；
//       --verify 可加载已有 JSON 复测一轮，确认推荐值在本机仍然成立。
//
// 设计要点:
//   - 负载形状复用 bench_mt（预写基线键 → 多线程并发写 → Flush → 50% 混合
//     读写），规模按 quick/full 两档缩小，保证单机分钟级完成。
//   - 搜索策略 = 分阶段坐标下降（非全网格）：每阶段固定其余参数，只扫一个
//     维度，胜者作为下一阶段基底。5 个阶段共 18 个候选，远小于全网格组合数。
//   - 抗热漂移：同一阶段内各候选在每轮中紧邻交错执行（轮 r 内按候选顺序各
//     跑一次），多轮取中位——机器发热/降频对各候选的影响近似均摊。
//   - 平局规则：中位写吞吐差距 < 3% 时取更保守候选（候选按保守→激进排序，
//     取满足阈值的最小下标），避免为噪声级收益付出更大内存/线程代价。
//   - 启发式直定项（不搜索）：wal_direct_encode / lock_free_backpressure /
//     async_rotation_io / compaction_heap_merge 恒开（P1 已验收无损正确性）；
//     memtable_shards=0 自适应；compaction_threads=1（库内单任务串行，调大
//     无收益）；block_cache_capacity = clamp(物理内存/4, 64MiB, 1GiB)。
//   - 实测搜索项：wal_spin_ns、write_buffer_bytes、flush 并行度、
//     memtable_bytes × immutable_stop_threshold、block_cache_shard_bits。
//   - 正确性优先：任一轮出现写失败/读丢失/串值，整个调参立即失败退出（与
//     bench_mt 同哲学），绝不把正确性存疑的配置写进推荐文件。
//   - 导出 JSON = 信封（机器指纹/负载口径/逐阶段实测依据/基线与胜者吞吐）
//     + options 扁平对象（options_json::Serialize）。加载端用 --verify：
//     工具手工抽出 options 子对象交给 options_json::Deserialize（该组件只
//     支持扁平对象，信封的嵌套结构由本工具处理）。
//   - 平台约束：源码内不写任何平台 #ifdef；OS/编译器名由 CMake 注入宏，
//     物理内存查询走 port::PhysicalMemoryBytes()（port 层两平台实现）。
//   - 库默认值策略不变：本工具只产出"本机推荐配置文件"，不改 Options 默认。
//
// 命令行:
//   lsm_tune [--mode quick|full] [--threads N] [--sync-wal 0|1]
//            [--out 文件.json] [--db-root 目录] [--verify 文件.json]
//   quick（默认）: 每候选 5 轮，预写 5 万键，每线程 5 万 ops；
//   full         : 每候选 7 轮，预写 20 万键，每线程 20 万 ops（≈验收口径）。
//   --verify     : 不搜索，加载 JSON 的 options 与负载口径复测 1 轮并对比。
//   --db-root    : 基准目录根（默认系统临时目录）；应指向原生文件系统，
//                  WSL /mnt/c 之类不落真盘的路径会让结论无效。
// 注意事项: 每轮使用独立数据库目录并 RAII 清理；导出前把 db_path 复位为库
//           默认 "./lsm_db"（临时目录会被删除，不应写进推荐配置）。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include "lsm/db.h"
#include "lsm/options_json.h"
#include "port/port.h"

// 构建系统注入的机器指纹宏（见 CMakeLists.txt 的 lsm_tune 目标）；
// 手工编译未注入时回落 "unknown"，不影响功能。
#ifndef LSM_TUNE_OS_NAME
#define LSM_TUNE_OS_NAME "unknown"
#endif
#ifndef LSM_TUNE_COMPILER
#define LSM_TUNE_COMPILER "unknown"
#endif

// 单调时钟：不受系统时间调整影响，适合测耗时。
using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;

// ============================================================================
// 基础辅助
// ============================================================================

// 功能: 返回自 t0 起经过的秒数（double）。
static double SecsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

// 功能: 严格解析十进制整数并做闭区间校验（命令行参数用）。
// 返回: 成功且在范围内 true；失败不改动 *value。
static bool ParseInt(const char* text, int minimum, int maximum, int* value) {
    if (!text || !value) return false;
    const char* end = text;
    // 循环: 定位字符串结尾，供 from_chars 使用。
    while (*end != '\0') ++end;
    int parsed = 0;
    const auto result = std::from_chars(text, end, parsed);
    // 拒绝：非法数字 / 有残余字符 / 越界。
    if (result.ec != std::errc{} || result.ptr != end ||
        parsed < minimum || parsed > maximum) return false;
    *value = parsed;
    return true;
}

// 功能: double → JSON 数字文本（%.17g 保证往返精度，整数不带小数点）。
static std::string JsonNum(double v) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%.17g", v);
    return buf;
}

// 功能: 取一组 double 的中位数（偶数个取中间两数平均）。空集返回 0。
static double Median(std::vector<double> values) {
    if (values.empty()) return 0;
    std::sort(values.begin(), values.end());
    const size_t n = values.size();
    // 分支: 奇数个取正中；偶数个取中间两数平均（quick 档 2 轮即此情形）。
    if (n % 2 == 1) return values[n / 2];
    return (values[n / 2 - 1] + values[n / 2]) / 2.0;
}

// 功能: 本地时间 ISO8601 文本（YYYY-MM-DDTHH:MM:SS，无时区后缀）。
// 说明: 单线程调用 std::localtime 安全；MSVC 侧已定义 _CRT_SECURE_NO_WARNINGS。
static std::string TimestampLocal() {
    const std::time_t t = std::time(nullptr);
    const std::tm* tmv = std::localtime(&t);
    char buf[32];
    // 分支: 取时失败（极罕见）→ 空串，JSON 里仍合法。
    if (!tmv) return {};
    std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", tmv);
    return buf;
}

// 功能: 读整个文件为字符串（--verify 加载 JSON 用）。失败返回 false。
static bool ReadFile(const fs::path& path, std::string* out) {
    std::ifstream in(path, std::ios::binary);
    if (!in) return false;
    out->assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    return true;
}

// 功能: 把文本写入文件（导出 JSON 用），自动创建父目录。失败返回 false。
static bool WriteFile(const fs::path& path, const std::string& text) {
    std::error_code ec;
    if (path.has_parent_path()) fs::create_directories(path.parent_path(), ec);
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) return false;
    out.write(text.data(), static_cast<std::streamsize>(text.size()));
    return out.good();
}

// ============================================================================
// JSON 信封处理（options_json 组件只支持扁平对象，嵌套信封在这里手工处理）
// ============================================================================

// 功能: 从信封文本中抽出 "key": { ... } 的完整对象子串（含花括号）。
// 原理: 定位键后扫描配对花括号，字符串字面量内的花括号不计深度
//       （跟踪 in_string 与反斜杠转义），保证 db_path 等含特殊字符也正确。
// 返回: 成功 true 且 *out 为子串；找不到/不配对 false。
static bool ExtractObject(const std::string& text, const std::string& key,
    std::string* out) {
    const std::string needle = "\"" + key + "\"";
    size_t pos = text.find(needle);
    if (pos == std::string::npos) return false;
    pos = text.find(':', pos + needle.size());
    if (pos == std::string::npos) return false;
    pos = text.find('{', pos + 1);
    if (pos == std::string::npos) return false;
    const size_t start = pos;
    int depth = 0;
    bool in_string = false, escaped = false;
    // 循环: 逐字符扫描直到深度归零（对象闭合）。
    for (size_t i = start; i < text.size(); ++i) {
        const char c = text[i];
        // 分支: 字符串内部——只跟踪转义与闭合引号，花括号不参与配对。
        if (in_string) {
            if (escaped) escaped = false;
            else if (c == '\\') escaped = true;
            else if (c == '"') in_string = false;
            continue;
        }
        if (c == '"') { in_string = true; continue; }
        if (c == '{') ++depth;
        else if (c == '}') {
            --depth;
            // 分支: 深度归零 → 截取完整对象返回。
            if (depth == 0) { *out = text.substr(start, i - start + 1); return true; }
        }
    }
    return false;
}

// 功能: 从信封文本中抽取顶层数字键 "key": <number>（如 final_write_ops）。
// 说明: 键名带引号精确匹配，不会误命中 flush_threads 之类的后缀相似键。
// 返回: 找到且数字合法 true；否则 false（调用方按"未记录"处理）。
static bool ExtractNumber(const std::string& text, const std::string& key,
    double* out) {
    const std::string needle = "\"" + key + "\"";
    const size_t pos = text.find(needle);
    if (pos == std::string::npos) return false;
    size_t i = text.find(':', pos + needle.size());
    if (i == std::string::npos) return false;
    ++i;
    // 循环: 跳过冒号后的空白。
    while (i < text.size() && (text[i] == ' ' || text[i] == '\t' ||
        text[i] == '\r' || text[i] == '\n')) ++i;
    char* end = nullptr;
    const double v = std::strtod(text.c_str() + i, &end);
    // 拒绝：没解析出数字 / 数字后不是合法分隔符（防止截到半个 token）。
    if (end == text.c_str() + i) return false;
    const char after = *end;
    if (after != ',' && after != '}' && after != ' ' && after != '\t' &&
        after != '\r' && after != '\n' && after != '\0') return false;
    *out = v;
    return true;
}

// 功能: 给 Serialize 产出的对象文本整体加 2 空格缩进（首行 "{" 除外），
//       使其作为信封的 "options" 值时层级对齐。末尾不带换行。
static std::string IndentObject(const std::string& s) {
    std::string out;
    size_t i = 0;
    bool first = true;
    // 循环: 按行切分；非首行前补 2 空格；跳过空行。
    while (i < s.size()) {
        size_t j = s.find('\n', i);
        if (j == std::string::npos) j = s.size();
        const std::string line = s.substr(i, j - i);
        if (!line.empty()) {
            if (!first) out += "  ";
            out += line;
            out += '\n';
        }
        first = false;
        i = j + 1;
    }
    // 去掉末尾换行，由调用方统一控制信封排版。
    if (!out.empty()) out.pop_back();
    return out;
}

// ============================================================================
// 运行配置与单轮负载
// ============================================================================

// 命令行配置。quick/full 决定默认规模与轮数；其余项见文件头命令行说明。
// ops_per_thread/preload_keys 可被 --verify 用文件记录值精确覆盖（0=按档位）。
struct Config {
    bool full = false;                 // full 档（默认 quick）
    int threads = 8;                   // 并发线程数（默认 min(核数,8)）
    int sync_wal = 0;                  // 每批 fsync（默认 0，与验收口径一致）
    std::string out = "lsm_best_options.json";  // 导出路径
    std::string db_root;               // 基准根目录（空 = 系统临时目录）
    std::string verify;                // 非空 = 复测模式，加载该 JSON
    int ops_override = 0;              // 每线程操作数覆盖（0=按档位默认）
    int preload_override = 0;          // 预写键数覆盖（0=按档位默认）

    int rounds() const { return full ? 7 : 5; }          // 每候选轮数
    int ops_per_thread() const {
        return ops_override > 0 ? ops_override : (full ? 200000 : 50000);
    }
    int preload_keys() const {
        return preload_override > 0 ? preload_override : (full ? 200000 : 50000);
    }
};

// 单轮负载的测量结果。valid=false 表示出现正确性错误，该轮作废。
struct RunResult {
    bool valid = false;
    double write_ops = 0;      // 并发写吞吐（ops/s，主评分）
    double mixed_ops = 0;      // 混合读写吞吐（ops/s，参考）
    uint64_t write_p95_ns = 0;    // 写延迟 P95（ns，每 64 次采样）
    uint64_t write_p99_ns = 0;    // 写延迟 P99（ns）
    uint64_t slowdowns = 0;    // 全程 slowdown 短睡次数
    uint64_t stops = 0;        // 全程 stop 阻塞次数
    size_t immutable_peak = 0; // immutable 队列峰值（背压健康度）
    uint64_t pending_bytes_snapshot = 0; // 收尾瞬时值，不是运行期峰值
    bool pending_snapshot_weak = true; // GetStats 默认弱一致；仅作诊断，不作严格守恒判定
};

// RAII 目录清理器：任何退出路径都删除本轮数据库目录；失败仅告警。
struct TempDirCleanup {
    fs::path path;
    ~TempDirCleanup() {
        std::error_code ec;
        fs::remove_all(path, ec);
        if (ec) std::fprintf(stderr, "lsm_tune cleanup failed: %s\n", ec.message().c_str());
    }
};

// 功能: 跑一轮完整负载（预写 → 并发写 → Flush → 混合读写 → Flush）。
// 原理: 与 bench_mt 同形状缩小规模；每轮独立目录从空库开始，排除上一轮
//       磁盘布局的干扰。写/读错误计数非零即 valid=false（正确性优先）。
// 参数: base=候选配置（db_path 在此被覆盖为轮次目录）; cfg=规模配置;
//       root=基准根目录; run_id/seq=目录唯一化。
// 返回: RunResult；DB 构造抛异常（非法配置/目录错误）也记为 invalid。
static RunResult RunOne(const lsm::Options& base, const Config& cfg,
    const fs::path& root, uint64_t run_id, int seq) {
    RunResult result;
    fs::path path;
    std::error_code ec;
    // 在 db-root 下独占创建本轮目录；不删除时间戳碰撞或其他进程拥有的路径。
    if (!bench::CreateUniqueDirectory(root,
            "lsm_tune_db_" + std::to_string(run_id) + "_" + std::to_string(seq),
            &path, &ec)) {
        std::fprintf(stderr, "cannot exclusively create run directory: %s\n", ec.message().c_str());
        return result;
    }
    TempDirCleanup cleanup{ path };

    lsm::Options opt = base;
    opt.db_path = path.string();
    // 测量轮不开写路径插桩：计时本身有开销，保持与 bench_mt 默认口径一致。
    opt.collect_write_path_stats = false;

    const int kKeys = cfg.preload_keys();
    const int kOps = cfg.ops_per_thread();
    const int kThreads = cfg.threads;
    const std::string val(100, 'x');   // 基线值固定 100 字节，读校验直接比内容

    try {
        // 作用域: DB 生命周期。析构时收尾落盘，随后 RAII 删除目录。
        lsm::DB db(opt);

        // ----------------------------------------------------------------
        // 阶段 1: 单线程预写基线键（混合阶段读数据集）。不计入吞吐评分。
        // ----------------------------------------------------------------
        int preload_errors = 0;
        // 循环: 顺序写 key_0..key_{kKeys-1}。
        for (int i = 0; i < kKeys; ++i) {
            if (!db.Put("key_" + std::to_string(i), val).ok()) ++preload_errors;
        }
        // 分支: 预写失败 → 本轮作废（后续读阶段无从校验）。
        if (preload_errors != 0) {
            std::fprintf(stderr, "preload failures: %d\n", preload_errors);
            return result;
        }

        // ----------------------------------------------------------------
        // 阶段 2: 多线程并发写（主评分）。键空间按线程号隔离 mt_<t>_<i>，
        // 每 64 次操作采 1 个 ns 精度延迟样本（线程独立容器，零共享争用）。
        // ----------------------------------------------------------------
        std::vector<std::vector<uint64_t>> latency_by_thread(kThreads);
        std::atomic<uint64_t> write_errors{ 0 };
        std::vector<std::thread> workers;
        workers.reserve(kThreads);
        const auto write_start = Clock::now();
        // 循环: 启动写线程。
        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&, t] {
                auto& samples = latency_by_thread[t];
                samples.reserve(static_cast<size_t>(kOps / 64 + 1));
                // 循环: 本线程写 kOps 个独占键；失败继续写完保持负载形状。
                for (int i = 0; i < kOps; ++i) {
                    const auto op_start = (i % 64 == 0) ? Clock::now() : Clock::time_point{};
                    const auto st = db.Put("mt_" + std::to_string(t) + "_" + std::to_string(i),
                        std::to_string(t) + ":" + std::to_string(i));
                    if (!st.ok()) {
                        write_errors.fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (i % 64 == 0)
                        samples.push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                Clock::now() - op_start).count()));
                }
            });
        }
        // 等全部写线程结束再停表：吞吐口径含最慢线程收尾。
        for (auto& w : workers) w.join();
        const double write_secs = SecsSince(write_start);
        // 分支: 任一写失败 → 本轮作废。
        if (write_errors.load(std::memory_order_relaxed) != 0) {
            std::fprintf(stderr, "concurrent write failures: %llu\n",
                (unsigned long long)write_errors.load());
            return result;
        }
        if (!(write_secs > 0.0) || !std::isfinite(write_secs)) { std::fprintf(stderr, "write duration unavailable\n"); return result; }
        const uint64_t write_total = static_cast<uint64_t>(kThreads) * kOps;
        result.write_ops = write_total / write_secs;

        // 合并延迟样本算 p95/p99（已 join，无并发访问）。
        std::vector<uint64_t> samples;
        // 循环: 拼接各线程样本。
        for (auto& s : latency_by_thread) samples.insert(samples.end(), s.begin(), s.end());
        // 分支: 有样本才排序取分位（最近秩分位，保留纳秒精度；避免亚微秒样本截断为 0）。
        if (samples.empty()) { std::fprintf(stderr, "write latency produced no samples\n"); return result; }
        {
            std::sort(samples.begin(), samples.end());
            result.write_p95_ns = samples[static_cast<size_t>(std::ceil(0.95 * samples.size())) - 1];
            result.write_p99_ns = samples[static_cast<size_t>(std::ceil(0.99 * samples.size())) - 1];
        }

        // 显式 Flush：混合阶段面对确定磁盘布局（与 bench_mt 一致）。
        // 分支: Flush 失败 → 本轮作废。
        if (!db.Flush().ok()) {
            std::fprintf(stderr, "flush after write phase failed\n");
            return result;
        }

        // ----------------------------------------------------------------
        // 阶段 3: 混合读写（参考评分）。偶数下标写 mix_<t>_<i>，奇数下标
        // 随机读基线键并校验值——守护"写触发的轮转/背压不得让读丢键串值"。
        // ----------------------------------------------------------------
        std::atomic<uint64_t> mixed_errors{ 0 };
        workers.clear();
        const auto mixed_start = Clock::now();
        // 循环: 启动混合线程；RNG 只用于读键选择（分流由下标奇偶决定）。
        for (int t = 0; t < kThreads; ++t) {
            workers.emplace_back([&, t] {
                std::mt19937_64 rng(static_cast<uint64_t>(t) * 987654321ULL + 17);
                std::string value;
                // 循环: 每线程 kOps 次操作，奇偶分流。
                for (int i = 0; i < kOps; ++i) {
                    // 分支: 偶数下标 → 写独占新键；奇数下标 → 随机读并校验。
                    if ((i % 2) == 0) {
                        const std::string key = "mix_" + std::to_string(t) + "_" + std::to_string(i);
                        const std::string mv = "mix:" + std::to_string(t) + ":" + std::to_string(i);
                        if (!db.Put(key, mv).ok())
                            mixed_errors.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        const std::string key = "key_" +
                            std::to_string(rng() % static_cast<uint64_t>(kKeys));
                        const auto st = db.Get(key, &value);
                        if (!st.ok() || value != val)
                            mixed_errors.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
        for (auto& w : workers) w.join();
        const double mixed_secs = SecsSince(mixed_start);
        // 分支: 混合阶段任一错误 → 本轮作废。
        if (mixed_errors.load(std::memory_order_relaxed) != 0) {
            std::fprintf(stderr, "mixed phase failures: %llu\n",
                (unsigned long long)mixed_errors.load());
            return result;
        }
        if (!(mixed_secs > 0.0) || !std::isfinite(mixed_secs)) { std::fprintf(stderr, "mixed duration unavailable\n"); return result; }
        const uint64_t mixed_total = static_cast<uint64_t>(kThreads) * kOps;
        result.mixed_ops = mixed_total / mixed_secs;

        // 收尾 Flush + 观测快照：背压计数取全程累计（含混合阶段 puts）。
        if (!db.Flush().ok()) {
            std::fprintf(stderr, "flush after mixed phase failed\n");
            return result;
        }
        // 保留 Flush 后的即时状态，用于观察工作负载结束时的剩余积压；
        // 不等待排空，以免把瞬时 backlog 误改成静止后的 0。该快照必须标记弱一致。
        const auto stats = db.GetStats();
        result.pending_snapshot_weak = stats.weakly_consistent;
        result.slowdowns = stats.write_slowdowns;
        result.stops = stats.write_stops;
        result.immutable_peak = stats.immutable_memtables_peak;
        result.pending_bytes_snapshot = stats.pending_compaction_bytes;
        result.valid = true;
    } catch (const std::exception& e) {
        // DB 构造/运行异常（非法配置、目录权限等）→ 本轮作废并打印原因。
        std::fprintf(stderr, "run exception: %s\n", e.what());
        return result;
    }
    return result;
}

// ============================================================================
// 分阶段坐标下降搜索
// ============================================================================

// 一个候选：完整配置 + 各轮结果 + 中位汇总。label 为展示用取值文本。
struct Candidate {
    std::string label;
    lsm::Options opt;
    std::vector<RunResult> runs;
    double median_write = 0;
    double median_mixed = 0;
    double median_p95 = 0;
    double median_p99 = 0;
    double median_slowdowns = 0;
    double median_stops = 0;
    double median_pending_bytes_snapshot = 0;   // D.4: 待归并字节中位（写停预警）
};

// 一个阶段：被扫描的选项维度 + 候选列表 + 胜者下标。
struct Stage {
    std::string name;               // 选项字段名（JSON evidence 用）
    std::vector<Candidate> cands;   // 按保守→激进排序（平局取小下标）
    size_t chosen = 0;
    bool tied = false;              // 是否触发 3% 平局规则
};

// 功能: 汇总候选各轮结果的中位数（写/混合吞吐、p95/p99、背压计数）。
static void Summarize(Candidate* c) {
    std::vector<double> w, m, p95, p99, sl, st, pb;
    // 循环: 逐轮收集各指标（轮次已在 RunStage 保证全部 valid）。
    for (const auto& r : c->runs) {
        w.push_back(r.write_ops);
        m.push_back(r.mixed_ops);
        p95.push_back(static_cast<double>(r.write_p95_ns));
        p99.push_back(static_cast<double>(r.write_p99_ns));
        sl.push_back(static_cast<double>(r.slowdowns));
        st.push_back(static_cast<double>(r.stops));
        pb.push_back(static_cast<double>(r.pending_bytes_snapshot));
    }
    c->median_write = Median(std::move(w));
    c->median_mixed = Median(std::move(m));
    c->median_p95 = Median(std::move(p95));
    c->median_p99 = Median(std::move(p99));
    c->median_slowdowns = Median(std::move(sl));
    c->median_stops = Median(std::move(st));
    c->median_pending_bytes_snapshot = Median(std::move(pb));   // D.4
}

// 功能: 执行一个阶段的全部轮次并选出胜者。
// 原理: 轮 r 内按候选顺序各跑一次（紧邻交错，抗机器热漂移）；全部轮完成后
//       取中位写吞吐最大者；与最大值差距 < 3% 的候选中取最小下标（保守优先）。
// 返回: 全部轮 valid 且选出胜者 true；任一轮正确性失败 false（调用方退出）。
static bool RunStage(Stage* stage, const Config& cfg, const fs::path& root,
    uint64_t run_id, int* seq) {
    const int rounds = cfg.rounds();
    std::printf("--- stage [%s]: %zu candidates x %d rounds ---\n",
        stage->name.c_str(), stage->cands.size(), rounds);
    // 双层循环: 外层轮次、内层候选——同轮内候选紧邻交错执行。
    for (int r = 0; r < rounds; ++r) {
        for (size_t c = 0; c < stage->cands.size(); ++c) {
            auto& cand = stage->cands[c];
            const RunResult res = RunOne(cand.opt, cfg, root, run_id, ++(*seq));
            // 分支: 正确性失败 → 整个调参中止（绝不推荐存疑配置）。
            if (!res.valid) {
                std::fprintf(stderr, "[ABORT] stage %s candidate %s round %d invalid\n",
                    stage->name.c_str(), cand.label.c_str(), r + 1);
                return false;
            }
            cand.runs.push_back(res);
            std::printf("  [%s] round %d/%d cand=%s: write=%.0f ops/s mixed=%.0f ops/s "
                "p95=%llu ns p99=%llu ns slowdowns=%llu stops=%llu\n",
                stage->name.c_str(), r + 1, rounds, cand.label.c_str(),
                res.write_ops, res.mixed_ops,
                (unsigned long long)res.write_p95_ns, (unsigned long long)res.write_p99_ns,
                (unsigned long long)res.slowdowns, (unsigned long long)res.stops);
        }
    }
    // 汇总中位并选胜者。
    double best = 0;
    // 循环: 求最大中位写吞吐。
    for (auto& cand : stage->cands) {
        Summarize(&cand);
        best = (std::max)(best, cand.median_write);
    }
    // 循环: 取满足 >= best*0.97 的最小下标（候选保守→激进排序，平局取保守）。
    stage->chosen = 0;
    for (size_t c = 0; c < stage->cands.size(); ++c) {
        if (stage->cands[c].median_write >= best * 0.97) {
            stage->chosen = c;
            stage->tied = (c != 0 && stage->cands[c].median_write < best);
            break;
        }
    }
    const auto& win = stage->cands[stage->chosen];
    std::printf("  => chosen %s (median write=%.0f ops/s, mixed=%.0f ops/s)%s\n",
        win.label.c_str(), win.median_write, win.median_mixed,
        stage->tied ? " [3% tie -> conservative]" : "");
    return true;
}

// 功能: 构造搜索基底配置 = bench_mt 覆盖口径 + 启发式直定项。
// 原理: 覆盖口径让轮转/flush/背压真实发生（memtable_entries=35000 等）；
//       启发式项是 P1 已验收"无损正确性、普遍正收益"的开关，直接恒开，
//       不浪费搜索预算；cache 容量按物理内存推导（探测失败回退 512MiB）。
static lsm::Options MakeBaseOptions(const Config& cfg, uint64_t ram_bytes) {
    lsm::Options opt;
    opt.sync_wal = cfg.sync_wal != 0;
    // --- bench_mt 同口径覆盖（括号为库默认）---
    // memtable 用库默认 64MiB/400000 条。
    opt.max_file_size = 16ull * 1024 * 1024;               // 默认 2MiB
    opt.max_bytes_for_level_base = 256ull * 1024 * 1024;   // 默认 64MiB
    opt.block_restart_interval = 8;                        // 默认 16
    opt.block_cache_shard_bits = 4;                        // 阶段 5 再扫 {4,8}
    // --- 启发式直定（不搜索）---
    opt.wal_direct_encode = true;          // P1-3 就地编码，WAL 字节不变
    opt.lock_free_backpressure = true;     // P1-5 背压快路径
    opt.async_rotation_io = true;          // P1-6 轮转 I/O 移出写锁
    opt.compaction_heap_merge = true;      // 阶段 4 min-heap 归并，输出逐字节相同
    opt.memtable_shards = 0;               // 分片数按预算与核数自适应
    opt.compaction_threads = 1;            // 库内单任务串行，调大无收益
    // cache = clamp(RAM/4, 64MiB, 1GiB)；RAM 探测失败（0）回退 512MiB。
    constexpr uint64_t kMiB = 1024ull * 1024;
    uint64_t cache = 512 * kMiB;
    // 分支: 探测到物理内存才按 1/4 推导并夹取上下限。
    if (ram_bytes > 0) {
        cache = ram_bytes / 4;
        cache = (std::max)(cache, 64 * kMiB);
        cache = (std::min)(cache, 1024 * kMiB);
    }
    opt.block_cache_capacity = static_cast<size_t>(cache);
    return opt;
}

// 功能: 生成阶段 4（memtable_bytes × stop 阈值）的 6 个组合候选。
// 说明: 单独成函数是因为双层组合循环较长；顺序保守→激进（小表/低阈值优先）。
static void BuildMemtableStage(Stage* stage, const lsm::Options& base) {
    stage->name = "memtable_bytes+immutable_stop_threshold";
    constexpr uint64_t kMiB = 1024ull * 1024;
    // 双层循环: 3 档表大小 × 3 档 stop 阈值（slowdown 恒 2，满足 stop>=slowdown）。
    // stop=8 为已调优库默认（慢态消除，docs/DownForce决策与写放大治理实测.md）。
    for (uint64_t mb : {4ull, 8ull, 16ull}) {
        for (size_t stop : {4u, 6u, 8u}) {
            Candidate c;
            c.opt = base;
            c.opt.memtable_bytes = static_cast<size_t>(mb * kMiB);
            c.opt.immutable_stop_threshold = stop;
            c.label = std::to_string(mb) + "MiB/stop" + std::to_string(stop);
            stage->cands.push_back(std::move(c));
        }
    }
}

// ============================================================================
// JSON 导出
// ============================================================================

// 功能: 组装导出信封（机器指纹/负载口径/逐阶段依据/基线与胜者吞吐/options）。
// 参数: stages=已完成阶段; export_opt=胜者配置（db_path 已复位默认）;
//       baseline/final=对照与复验吞吐; cfg/cores/ram=机器与负载指纹。
static std::string BuildExportJson(const std::vector<Stage>& stages,
    const lsm::Options& export_opt, double baseline_write, double final_write,
    double final_mixed, const Config& cfg, unsigned cores, uint64_t ram) {
    using lsm::options_json::detail::Quote;
    std::string j = "{\n";
    j += "  \"generator\": \"lsm_tune\",\n";
    // D.4 schema 版本演进：version=3 在 v2 基础上统一纳秒分位数和瞬时 pending 快照字段。
    //   加载端（--verify 与 options_json::Deserialize）只读 \"options\" 子对象，
    //   因此 v1/v2 旧文件仍可加载；缺少新增 evidence 字段不影响 Options 反序列化。
    j += "  \"version\": 3,\n";
    j += "  \"schema_notes\": \"v3: nearest-rank nanosecond latency; pending bytes are final instantaneous snapshots, not peaks; v1/v2 options remain loadable\",\n";
    j += "  \"generated_at\": " + Quote(TimestampLocal()) + ",\n";
    // 机器指纹：换机器后应重跑调参，此指纹用于人工判断文件是否过期。
    j += "  \"machine\": {\"os\": " + Quote(LSM_TUNE_OS_NAME) +
        ", \"cores\": " + JsonNum(cores) +
        ", \"ram_bytes\": " + JsonNum(static_cast<double>(ram)) +
        ", \"compiler\": " + Quote(LSM_TUNE_COMPILER) + "},\n";
    // 负载口径：推荐值只对该口径负责，换负载形状须重跑（文件头已声明）。
    j += "  \"workload\": {\"mode\": " + Quote(cfg.full ? "full" : "quick") +
        ", \"threads\": " + JsonNum(cfg.threads) +
        ", \"preload_keys\": " + JsonNum(cfg.preload_keys()) +
        ", \"ops_per_thread\": " + JsonNum(cfg.ops_per_thread()) +
        ", \"sync_wal\": " + (cfg.sync_wal ? "true" : "false") +
        ", \"rounds_per_candidate\": " + JsonNum(cfg.rounds()) +
        ", \"latency_sample_interval\": 64, \"value_bytes\": 100},\n";
    j += "  \"baseline_write_ops\": " + JsonNum(baseline_write) + ",\n";
    j += "  \"final_write_ops\": " + JsonNum(final_write) + ",\n";
    j += "  \"final_mixed_ops\": " + JsonNum(final_mixed) + ",\n";
    // 逐阶段实测依据：每个候选的中位指标 + 胜者 + 选择理由。
    j += "  \"evidence\": [\n";
    // 循环: 逐阶段输出对象。
    for (size_t s = 0; s < stages.size(); ++s) {
        const auto& st = stages[s];
        j += "    {\n";
        j += "      \"stage\": " + Quote(st.name) + ",\n";
        j += "      \"chosen\": " + Quote(st.cands[st.chosen].label) + ",\n";
        j += "      \"reason\": " + Quote(std::string("highest median write ops/s") +
            (st.tied ? "; within 3% tie -> conservative candidate" : "")) + ",\n";
        j += "      \"candidates\": [\n";
        // 循环: 逐候选输出中位指标。
        for (size_t c = 0; c < st.cands.size(); ++c) {
            const auto& cd = st.cands[c];
            j += "        {\"value\": " + Quote(cd.label) +
                ", \"median_write_ops\": " + JsonNum(cd.median_write) +
                ", \"median_mixed_ops\": " + JsonNum(cd.median_mixed) +
                ", \"median_write_p95_ns\": " + JsonNum(cd.median_p95) +
                ", \"median_write_p99_ns\": " + JsonNum(cd.median_p99) +
                ", \"median_slowdowns\": " + JsonNum(cd.median_slowdowns) +
                ", \"median_stops\": " + JsonNum(cd.median_stops) +
                ", \"median_pending_bytes_snapshot\": " + JsonNum(cd.median_pending_bytes_snapshot) +
                ", \"pending_bytes_snapshot_semantics\": \"weakly_consistent\"" +
                ", \"rounds\": " + JsonNum(static_cast<double>(cd.runs.size())) + "}";
            j += (c + 1 < st.cands.size()) ? ",\n" : "\n";
        }
        j += "      ]\n";
        j += "    }";
        j += (s + 1 < stages.size()) ? ",\n" : "\n";
    }
    j += "  ],\n";
    // options 扁平对象：加载端（--verify 或用户程序）经 options_json::Deserialize。
    j += "  \"options\": " + IndentObject(lsm::options_json::Serialize(export_opt)) + "\n";
    j += "}\n";
    return j;
}

// ============================================================================
// 复测模式（--verify）
// ============================================================================

// 功能: 加载已有推荐 JSON，按文件记录的负载口径复测 1 轮并对比记录值。
// 原理: 信封嵌套结构由 ExtractObject/ExtractNumber 处理，options 子对象交
//       options_json::Deserialize；负载口径尽量还原文件记录（线程/规模），
//       使复测数字与 final_write_ops 可比。
// 返回: 0=复测通过；1=正确性失败；2=文件/解析错误。
static int RunVerify(const Config& cli_cfg, const fs::path& root, uint64_t run_id) {
    std::string text;
    // 分支: 文件读不到 → 参数错误退出。
    if (!ReadFile(cli_cfg.verify, &text)) {
        std::fprintf(stderr, "cannot read verify file: %s\n", cli_cfg.verify.c_str());
        return 2;
    }
    std::string options_text;
    // 分支: 信封缺 options 对象 → 不是本工具产出的文件。
    if (!ExtractObject(text, "options", &options_text)) {
        std::fprintf(stderr, "verify file has no \"options\" object\n");
        return 2;
    }
    lsm::Options opt;   // 以库默认为基底，缺失键保持默认（组件契约）
    std::string error;
    if (!lsm::options_json::Deserialize(options_text, &opt, &error)) {
        std::fprintf(stderr, "options parse failed: %s\n", error.c_str());
        return 2;
    }
    // 还原文件记录的负载口径（缺键回退 CLI/quick 默认）；sync_wal 以 options 为准。
    Config cfg = cli_cfg;
    double d = 0;
    if (ExtractNumber(text, "threads", &d) && d >= 1 && d <= 256)
        cfg.threads = static_cast<int>(d);
    // 精确还原文件记录的负载规模（覆盖档位默认值），使复测数字与记录可比。
    // 分支: 记录值在 int 正数范围内才采纳；缺键保持档位默认。
    if (ExtractNumber(text, "ops_per_thread", &d) &&
        d >= 1 && d <= 2000000000.0)
        cfg.ops_override = static_cast<int>(d);
    if (ExtractNumber(text, "preload_keys", &d) &&
        d >= 1 && d <= 2000000000.0)
        cfg.preload_override = static_cast<int>(d);
    cfg.sync_wal = opt.sync_wal ? 1 : 0;
    std::printf("=== verify mode: file=%s threads=%d ops/thread=%d preload=%d sync_wal=%d ===\n",
        cli_cfg.verify.c_str(), cfg.threads, cfg.ops_per_thread(),
        cfg.preload_keys(), cfg.sync_wal);
    // D.4: 平台口径对比——推荐值只对生成平台负责。文件记录的 os 与本机
    // 不一致时告警（如 Windows 生成的文件在 Linux 复测，fsync/调度差异显著，
    // 应在本机重跑 lsm_tune 而非直接沿用）。提取 "os": "..." 字段。
    {
        const std::string os_key = "\"os\": \"";
        const auto pos = text.find(os_key);
        if (pos != std::string::npos) {
            const auto start = pos + os_key.size();
            const auto end = text.find('"', start);
            if (end != std::string::npos) {
                const std::string file_os = text.substr(start, end - start);
                std::printf("[VERIFY] platform: file=%s current=%s%s\n",
                    file_os.c_str(), LSM_TUNE_OS_NAME,
                    file_os == LSM_TUNE_OS_NAME ? "" :
                    "  [WARN: cross-platform, re-tune on this OS for valid results]");
            }
        }
    }
    const RunResult res = RunOne(opt, cfg, root, run_id, 1);
    // 分支: 复测正确性失败 → 推荐配置在本机不可用，退出码 1。
    if (!res.valid) {
        std::fprintf(stderr, "[VERIFY FAIL] correctness errors with recommended options\n");
        return 1;
    }
    std::printf("[VERIFY] write=%.0f ops/s mixed=%.0f ops/s p95=%llu ns p99=%llu ns "
        "slowdowns=%llu stops=%llu pending_bytes_snapshot=%llu pending_snapshot=%s\n", res.write_ops, res.mixed_ops,
        (unsigned long long)res.write_p95_ns, (unsigned long long)res.write_p99_ns,
        (unsigned long long)res.slowdowns, (unsigned long long)res.stops,
        (unsigned long long)res.pending_bytes_snapshot,
        res.pending_snapshot_weak ? "weakly_consistent" : "quiescent");
    // 分支: 文件记录了 final_write_ops 才做对比（旧文件/手工文件可能没有）。
    if (ExtractNumber(text, "final_write_ops", &d) && d > 0) {
        const double ratio = res.write_ops / d;
        std::printf("[VERIFY] recorded final_write_ops=%.0f, measured/recorded=%.2f%s\n",
            d, ratio, ratio < 0.8 ? "  [WARN: >20% below recorded, consider re-tuning]" : "");
    }
    return 0;
}

// ============================================================================
// 入口
// ============================================================================

// 功能: 打印用法（参数错误时调用）。
static void PrintUsage() {
    std::fprintf(stderr,
        "usage: lsm_tune [--mode quick|full] [--threads N] [--sync-wal 0|1]\n"
        "                [--out file.json] [--db-root dir] [--verify file.json]\n"
        "  quick (default): 5 rounds/candidate, 50000 preload keys, 50000 ops/thread\n"
        "  full           : 7 rounds/candidate, 200000 preload keys, 200000 ops/thread\n"
        "  --verify       : load a recommended JSON and re-measure one round\n");
}

// 功能: 调参工具入口。解析命令行 → 探测机器 → （verify 或 搜索）→ 导出 JSON。
// 返回: 0=成功；1=正确性失败；2=参数/文件错误。
int main(int argc, char** argv) {
    Config cfg;
    bool threads_set = false;
    // 循环: 逐项解析 "--key value" 形式参数；未知键/缺值/非法值 → 用法错误。
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        const auto need_value = [&](const char* name) -> const char* {
            // 分支: 键后无值 → 报错退出（lambda 内直接终止进程）。
            if (i + 1 >= argc) {
                std::fprintf(stderr, "missing value for %s\n", name);
                PrintUsage();
                std::exit(2);
            }
            return argv[++i];
        };
        if (arg == "--mode") {
            const std::string v = need_value("--mode");
            if (v == "quick") cfg.full = false;
            else if (v == "full") cfg.full = true;
            else { PrintUsage(); return 2; }
        } else if (arg == "--threads") {
            if (!ParseInt(need_value("--threads"), 1, 256, &cfg.threads)) { PrintUsage(); return 2; }
            threads_set = true;
        } else if (arg == "--sync-wal") {
            if (!ParseInt(need_value("--sync-wal"), 0, 1, &cfg.sync_wal)) { PrintUsage(); return 2; }
        } else if (arg == "--out") {
            cfg.out = need_value("--out");
        } else if (arg == "--db-root") {
            cfg.db_root = need_value("--db-root");
        } else if (arg == "--verify") {
            cfg.verify = need_value("--verify");
        } else if (arg == "--help" || arg == "-h") {
            PrintUsage();
            return 0;
        } else {
            std::fprintf(stderr, "unknown argument: %s\n", arg.c_str());
            PrintUsage();
            return 2;
        }
    }

    // 机器探测：核数决定默认线程数；物理内存决定 cache 容量（port 层实现）。
    const unsigned hc = std::thread::hardware_concurrency();
    const unsigned cores = hc > 0 ? hc : 1;
    // 分支: 用户未指定线程数 → 默认 min(核数, 8)，与验收口径上限一致。
    if (!threads_set) cfg.threads = static_cast<int>((std::min)(cores, 8u));
    const uint64_t ram = lsm::port::PhysicalMemoryBytes();

    // 基准根目录：默认系统临时目录；创建失败直接退出。
    const fs::path root = cfg.db_root.empty() ? fs::temp_directory_path() : fs::path(cfg.db_root);
    std::error_code ec;
    fs::create_directories(root, ec);
    if (ec) {
        std::fprintf(stderr, "cannot create db-root: %s\n", ec.message().c_str());
        return 2;
    }
    const uint64_t run_id = static_cast<uint64_t>(Clock::now().time_since_epoch().count());

    std::printf("=== lsm_tune: os=%s cores=%u ram=%llu MiB compiler=%s ===\n",
        LSM_TUNE_OS_NAME, cores, (unsigned long long)(ram / (1024 * 1024)), LSM_TUNE_COMPILER);

    // 分支: --verify 复测模式，不搜索。
    if (!cfg.verify.empty()) return RunVerify(cfg, root, run_id);

    std::printf("mode=%s threads=%d preload=%d ops/thread=%d rounds=%d sync_wal=%d\n",
        cfg.full ? "full" : "quick", cfg.threads, cfg.preload_keys(),
        cfg.ops_per_thread(), cfg.rounds(), cfg.sync_wal);
    std::printf("db-root: %s\n", root.string().c_str());

    int seq = 0;
    const lsm::Options base = MakeBaseOptions(cfg, ram);
    std::printf("heuristics: direct_encode=1 lockfree_bp=1 async_rotate=1 heap_merge=1 "
        "shards=auto compaction_threads=1 cache=%zu MiB\n",
        base.block_cache_capacity / (1024 * 1024));

    // ------------------------------------------------------------------
    // 对照基线：纯库默认 Options（不含任何覆盖/启发式），同负载跑 1 轮。
    // 用于回答"调参相对出厂默认赚了多少"。
    // ------------------------------------------------------------------
    lsm::Options factory;
    factory.sync_wal = cfg.sync_wal != 0;
    std::printf("--- baseline (factory defaults) ---\n");
    const RunResult baseline_run = RunOne(factory, cfg, root, run_id, ++seq);
    // 分支: 基线轮正确性失败 → 环境本身有问题，中止。
    if (!baseline_run.valid) {
        std::fprintf(stderr, "[ABORT] baseline run invalid\n");
        return 1;
    }
    std::printf("  baseline write=%.0f ops/s mixed=%.0f ops/s\n",
        baseline_run.write_ops, baseline_run.mixed_ops);

    // ------------------------------------------------------------------
    // 分阶段坐标下降：每阶段胜者作为下一阶段基底。
    // 阶段顺序按"影响面从大到小"：WAL 等待 → 写缓冲 → flush 并行 →
    // memtable/背压 → cache 分片。
    // ------------------------------------------------------------------
    std::vector<Stage> stages;
    lsm::Options current = base;

    // 阶段 1: wal_spin_ns（0=cv 路径；8k/12k/20k=自旋+park，建议区间 8~20µs）。
    {
        Stage st;
        st.name = "wal_spin_ns";
        // 循环: 保守（0，库默认）→ 激进（20µs）。
        for (uint32_t ns : {0u, 8000u, 12000u, 20000u}) {
            Candidate c;
            c.opt = current;
            c.opt.wal_spin_ns = ns;
            c.label = std::to_string(ns);
            st.cands.push_back(std::move(c));
        }
        if (!RunStage(&st, cfg, root, run_id, &seq)) return 1;
        current = st.cands[st.chosen].opt;
        stages.push_back(std::move(st));
    }
    // 阶段 2: write_buffer_bytes。sync_wal=true 时 DB 强制 0，跳过搜索。
    // 分支: 仅 sync=0 才有意义（先落盘再确认的口径不能攒缓冲）。
    if (cfg.sync_wal == 0) {
        Stage st;
        st.name = "write_buffer_bytes";
        // 循环: 0（关闭）→ 64KiB（P1 套餐值）→ 256KiB。
        for (size_t bytes : {0u, 65536u, 262144u}) {
            Candidate c;
            c.opt = current;
            c.opt.write_buffer_bytes = bytes;
            c.label = std::to_string(bytes);
            st.cands.push_back(std::move(c));
        }
        if (!RunStage(&st, cfg, root, run_id, &seq)) return 1;
        current = st.cands[st.chosen].opt;
        stages.push_back(std::move(st));
    } else {
        std::printf("--- stage [write_buffer_bytes] skipped: sync_wal=1 forces 0 ---\n");
        current.write_buffer_bytes = 0;
    }
    // 阶段 3: flush 并行度（flush_threads 与 parallel_flush_builders 同步抬），
    // 并纳入本轮新增的「就绪即落盘自适应」（parallel_flush_builders<0）：
    //   -1+1 = 串行一张一张（不抢 CPU）；-1+4 = 并行构建、worker 就绪即落盘。
    {
        Stage st;
        st.name = "flush_threads+parallel_flush_builders";
        // 循环: 1（严格串行）→ 2 → 4（P1 套餐值）→ adaptive 两档。
        for (int n : {1, 2, 4}) {
            Candidate c;
            c.opt = current;
            c.opt.flush_threads = n;
            c.opt.parallel_flush_builders = n;
            c.label = std::to_string(n);
            st.cands.push_back(std::move(c));
        }
        for (int ft : {1, 4}) {
            Candidate c;
            c.opt = current;
            c.opt.flush_threads = ft;
            c.opt.parallel_flush_builders = -1;   // 就绪即落盘自适应
            c.label = std::string("adapt") + std::to_string(ft);
            st.cands.push_back(std::move(c));
        }
        if (!RunStage(&st, cfg, root, run_id, &seq)) return 1;
        current = st.cands[st.chosen].opt;
        stages.push_back(std::move(st));
    }
    // 阶段 4: memtable_bytes × immutable_stop_threshold（6 组合）。
    {
        Stage st;
        BuildMemtableStage(&st, current);
        if (!RunStage(&st, cfg, root, run_id, &seq)) return 1;
        current = st.cands[st.chosen].opt;
        stages.push_back(std::move(st));
    }
    // 阶段 5: block_cache_shard_bits（16 片 vs 256 片的 LRU 锁争用差异）。
    {
        Stage st;
        st.name = "block_cache_shard_bits";
        // 循环: 4（库默认）→ 8（bench_mt 覆盖值）。
        for (int bits : {4, 8}) {
            Candidate c;
            c.opt = current;
            c.opt.block_cache_shard_bits = bits;
            c.label = std::to_string(bits);
            st.cands.push_back(std::move(c));
        }
        if (!RunStage(&st, cfg, root, run_id, &seq)) return 1;
        current = st.cands[st.chosen].opt;
        stages.push_back(std::move(st));
    }

    // ------------------------------------------------------------------
    // D.4 full 档专属候选（quick 档跳过，控制搜索预算）：
    //   阶段 6: 归并并行度（max_parallel_compactions + compaction_threads）。
    //   阶段 7: 归并策略（leveled / hybrid；size-tiered 本负载 WA 不降反升，
    //           实测见 docs/DownForce决策与写放大治理实测.md，故不入候选）。
    //   压缩配置候选依赖 C.5（本机无 LZ4/Zstd 库，暂不可用）——待依赖引入
    //   后在此追加 compression 阶段；当前以 pending_bytes 观测写停预警。
    // ------------------------------------------------------------------
    if (cfg.full) {
        // 阶段 6: 归并并行度（1=串行默认 → 2 → 4）。
        {
            Stage st;
            st.name = "max_parallel_compactions+compaction_threads";
            for (int n : {1, 2, 4}) {
                Candidate c;
                c.opt = current;
                c.opt.max_parallel_compactions = n;
                c.opt.compaction_threads = n;
                c.label = std::to_string(n);
                st.cands.push_back(std::move(c));
            }
            if (!RunStage(&st, cfg, root, run_id, &seq)) return 1;
            current = st.cands[st.chosen].opt;
            stages.push_back(std::move(st));
        }
        // 阶段 7: 归并策略（leveled 默认 → hybrid）。
        {
            Stage st;
            st.name = "compaction_style";
            for (auto style : {lsm::CompactionStyle::kLeveled, lsm::CompactionStyle::kHybrid}) {
                Candidate c;
                c.opt = current;
                c.opt.compaction_style = style;
                c.label = lsm::CompactionStyleName(style);
                st.cands.push_back(std::move(c));
            }
            if (!RunStage(&st, cfg, root, run_id, &seq)) return 1;
            current = st.cands[st.chosen].opt;
            stages.push_back(std::move(st));
        }
    }

    // ------------------------------------------------------------------
    // 胜者复验：full 档 2 轮 / quick 档 1 轮，确认搜索结论可复现。
    // ------------------------------------------------------------------
    const int final_rounds = cfg.full ? 2 : 1;
    std::printf("--- final recheck (%d round(s)) ---\n", final_rounds);
    std::vector<double> final_writes, final_mixeds;
    // 循环: 复验轮次；任一轮正确性失败即中止。
    for (int r = 0; r < final_rounds; ++r) {
        const RunResult res = RunOne(current, cfg, root, run_id, ++seq);
        if (!res.valid) {
            std::fprintf(stderr, "[ABORT] final recheck round %d invalid\n", r + 1);
            return 1;
        }
        final_writes.push_back(res.write_ops);
        final_mixeds.push_back(res.mixed_ops);
        std::printf("  recheck %d/%d: write=%.0f ops/s mixed=%.0f ops/s\n",
            r + 1, final_rounds, res.write_ops, res.mixed_ops);
    }
    const double final_write = Median(std::move(final_writes));
    const double final_mixed = Median(std::move(final_mixeds));
    const double gain = baseline_run.write_ops > 0 ? final_write / baseline_run.write_ops : 0;
    std::printf("=== result: baseline=%.0f -> tuned=%.0f ops/s (%.2fx) ===\n",
        baseline_run.write_ops, final_write, gain);
    // 分支: 调参不优于出厂默认 → 显式告警（仍导出，由使用者决断）。
    if (final_write < baseline_run.write_ops)
        std::printf("[WARN] tuned config slower than factory defaults on this machine; "
            "review evidence before adopting\n");

    // ------------------------------------------------------------------
    // 导出 JSON：db_path 复位库默认（临时目录已清理，不应写进推荐配置）。
    // ------------------------------------------------------------------
    lsm::Options export_opt = current;
    export_opt.db_path = "./lsm_db";
    const std::string json = BuildExportJson(stages, export_opt,
        baseline_run.write_ops, final_write, final_mixed, cfg, cores, ram);
    const fs::path out_path(cfg.out);
    // 分支: 写文件失败（权限/路径）→ 退出码 2，但搜索结论已打印在 stdout。
    if (!WriteFile(out_path, json)) {
        std::fprintf(stderr, "cannot write output file: %s\n", out_path.string().c_str());
        return 2;
    }
    std::error_code abs_ec;
    const fs::path abs = fs::absolute(out_path, abs_ec);
    std::printf("recommended options written to: %s\n",
        (abs_ec ? out_path : abs).string().c_str());
    std::printf("load it with: lsm_tune --verify \"%s\"\n", cfg.out.c_str());
    return 0;
}