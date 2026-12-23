// ============================================================================
// 文件: benchmarks/lsm_soak.cpp
// 模块: A.7 长稳测试框架（soak）
// 职责: 可配时长/键空间/读写比/值大小分布的持续负载；周期采样 GetStats +
//       进程 RSS/句柄数；结束后全量键校验 + 关库重开再校验；输出趋势判定
//       （内存无持续增长、句柄无泄漏、校验 0 错）。
//
// 负载模型（确定性，保证结束校验可逐键断言精确值）:
//   - 键 k<id>，id ∈ [0, keys)。写者线程 t 只碰 id % threads == t 的键，
//     跨线程无同键覆盖 → 每键最终值 = 该键最后一次写入的 (seq, 长度, 填充)。
//   - 值 = 8 字节小端 seq + 填充字符 'a' + (seq % 26)，长度按四档分布
//     {vmin, 2×vmin, 4×vmin, vmax} 由 seq % 4 选档（可配上下界）。
//   - 每键写次数 seq = 1 + 访问次数；op 序号 n 映射 id = (n×threads + t)，
//     故 seq = n / keys + 1，校验时由 keys/threads/总写数纯算术重建。
//   - 读线程只读不写：随机 id 点查，NotFound（尚未写入）与命中都合法；
//     命中时按同键写者的确定性规则无法预知 seq → 只校验值格式自洽
//     （长度 ≥ 8、首 8 字节 seq ≥ 1、填充字符与 seq % 26 一致），
//     精确值校验统一放在结束后的静止态全量校验里做。
//
// 判定口径（报告尾部打印，任一 FAIL 则退出码 1）:
//   - 错误数: 运行期 Put/Get 非 OK（Get NotFound 除外）必须为 0。
//   - RSS 趋势: 预热段之后的采样做首尾 halves 均值对比，
//     后半均值 > 前半 × 1.20 且绝对增量 > 64MiB → FAIL（持续增长）。
//     64MiB 底噪豁免覆盖 block cache（默认 64MiB）预热与分配器缓存。
//   - 句柄趋势: 同法，后半均值 > 前半 × 1.20 且绝对增量 > 64 → FAIL。
//   - 全量校验: 静止态逐键比对精确值，0 错。
//   - 重启校验: 析构后重开同目录，再逐键比对，0 错（走 MANIFEST/WAL 恢复）。
//
// 用法: lsm_soak [--seconds N] [--keys N] [--threads N] [--read-pct N]
//                [--vmin N] [--vmax N] [--sample-secs N] [--dir PATH]
//                [--report PATH] [--sync] [--keep] [--profile]
//   缺省: 60s 冒烟档 / 100000 键 / 4 写线程 / 读 20% / 值 64..1024B /
//         每 5s 采样 / 临时目录 lsm_soak_db / 不保留数据。
//   1 小时基线档: --seconds 3600 --keys 1000000 --report soak_1h.txt
//   平台采样分支仅限本工具（库业务代码的平台判断只在 port/port.h 与
//   CMakeLists.txt，此处沿用 bench_write_contention.cpp 的辅助代码惯例）。
// ============================================================================
#include <algorithm>
#include <atomic>
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include <charconv>
#include <limits>
#include <chrono>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <sstream>
#include <thread>
#include <vector>

#include "lsm/db.h"
#include "lsm/options.h"
#include "lsm/status.h"

#ifdef _WIN32
// GetProcessHandleCount 声明受 _WIN32_WINNT 版本宏门控，先抬到 Win10 再包含系统头。
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0A00
#endif
#include <windows.h>
#include <psapi.h>      // GetProcessMemoryInfo（RSS 采样）
#include <dbghelp.h>    // MiniDumpWriteDump（崩溃现场转储，排查偶发段错误）
#pragma comment(lib, "psapi.lib")
#pragma comment(lib, "dbghelp.lib")
#else
#include <unistd.h>
#include <dirent.h>
#include <fstream>
#endif

namespace {

#if defined(__GNUC__) || defined(__clang__)
    __attribute__((format(printf, 2, 3)))
#endif
    void SoakLog(FILE* report, const char* fmt, ...) {
        va_list stdout_args;
        va_start(stdout_args, fmt);
        va_list report_args;
        va_copy(report_args, stdout_args);
        std::vprintf(fmt, stdout_args);
        if (report) std::vfprintf(report, fmt, report_args);
        va_end(report_args);
        va_end(stdout_args);
    }


#ifdef _WIN32
    // ---------------- 崩溃现场转储（排查偶发段错误用） ----------------
    // 功能: 未处理异常过滤器——把崩溃线程上下文与全进程内存写成 minidump
    //   （lsm_soak_crash.dmp，当前工作目录），再放行默认处置（进程终止）。
    // 注意: 过滤器内只做最小 Win32 调用，不碰 CRT 锁/堆，避免二次崩溃。
    LONG WINAPI CrashDumpFilter(EXCEPTION_POINTERS* ep) {
        HANDLE f = ::CreateFileA("lsm_soak_crash.dmp", GENERIC_WRITE, 0, nullptr,
                                 CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (f != INVALID_HANDLE_VALUE) {
            MINIDUMP_EXCEPTION_INFORMATION mei{};
            mei.ThreadId = ::GetCurrentThreadId();
            mei.ExceptionPointers = ep;
            mei.ClientPointers = FALSE;
            ::MiniDumpWriteDump(::GetCurrentProcess(), ::GetCurrentProcessId(), f,
                                MiniDumpWithFullMemory, &mei, nullptr, nullptr);
            ::CloseHandle(f);
        }
        return EXCEPTION_EXECUTE_HANDLER;
    }
#endif

    // ---------------- 配置 ----------------
    struct Config {
        int      seconds = 60;          // 负载时长（秒）
        uint64_t keys = 100000;         // 键空间大小（个）
        int      threads = 4;           // 写者线程数（个）
        int      read_pct = 20;         // 读操作占比（%），0 = 纯写
        size_t   vmin = 64;             // 值长度下界（字节，含 8 字节 seq 头）
        size_t   vmax = 1024;           // 值长度上界（字节）
        int      sample_secs = 5;       // 采样周期（秒）
        bool     sync = false;          // 每批 WAL fsync（默认关，吞吐口径）
        bool     keep = false;          // 结束后保留库目录（默认清理）
        bool     profile = false;       // 是否输出 profile 诊断区块
        bool     measure_write_path = false; // 是否启用写路径内部计时/工作量计数
        bool     measure_write_path_explicit = false;
        uint32_t stats_sample_every = 64; // 0=只统计 eligible；1=全采样；N=每 N 次采样
        std::string dir;                // 库目录（缺省临时目录下 lsm_soak_db）
        std::string report;             // 报告输出文件（缺省只打 stdout）
        uint64_t min_flushes_during_load = 0; // 负载阶段最少完成的自动 Flush 数；0=关闭门禁
        uint64_t min_compactions = 0; // 本次运行最少真实 Compaction 次数；0=关闭门禁
    };

    bool ParseStrictInt(const char* text, int* value) {
        if (!text || !*text || !value) return false;
        const char* end = text + std::strlen(text);
        int parsed = 0;
        const auto result = std::from_chars(text, end, parsed, 10);
        if (result.ec != std::errc{} || result.ptr != end) return false;
        *value = parsed;
        return true;
    }

    bool ParseStrictU64(const char* text, uint64_t* value) {
        if (!text || !*text || !value) return false;
        const char* end = text + std::strlen(text);
        uint64_t parsed = 0;
        const auto result = std::from_chars(text, end, parsed, 10);
        if (result.ec != std::errc{} || result.ptr != end) return false;
        *value = parsed;
        return true;
    }

    // 从环境变量读取无符号十进制整数；非法、溢出或尾随字符均拒绝，
    // 避免实验配置被静默截断后误报成覆盖充分。
    bool ReadEnvU64(const char* name, uint64_t* value) {
        if (!name || !value) return false;
        const char* text = std::getenv(name);
        if (!text || !*text) return true;
        const char* end = text + std::strlen(text);
        uint64_t parsed = 0;
        const auto result = std::from_chars(text, end, parsed, 10);
        if (result.ec != std::errc{} || result.ptr != end) return false;
        *value = parsed;
        return true;
    }

    bool ReadEnvSize(const char* name, size_t* value) {
        uint64_t parsed = 0;
        if (!ReadEnvU64(name, &parsed) ||
            parsed > static_cast<uint64_t>((std::numeric_limits<size_t>::max)()))
            return false;
        if (std::getenv(name) && parsed == 0) return false;
        if (std::getenv(name)) *value = static_cast<size_t>(parsed);
        return true;
    }

    // 一次周期采样的全部观测值。纯值类型。
    struct Sample {
        double   elapsed_s = 0;         // 距负载开始（秒）
        uint64_t write_entries = 0, gets = 0; // 已应用写入条目数/读取次数
        uint64_t write_calls = 0, write_successes = 0, write_failures = 0;
        uint64_t write_error_not_found = 0, write_error_corruption = 0;
        uint64_t write_error_io = 0, write_error_invalid_argument = 0, write_error_busy = 0;
        uint64_t flushes = 0, compactions = 0;
        size_t   imm = 0, imm_peak = 0; // immutable 队列长度/历史峰值
        size_t   flush_q = 0, compact_q = 0;   // waiting queue only
        size_t   flush_backlog = 0, compact_backlog = 0; // queued + running
        uint64_t slowdowns = 0, stops = 0;     // 背压触发次数
        size_t   arena = 0;             // 活跃 memtable arena 字节
        uint64_t level_bytes_total = 0; // 各层 SST 总字节
        uint64_t pending_bytes = 0;     // 待归并字节估算（C.3 写停预警）
        size_t   rss_bytes = 0;         // 进程 RSS（字节）
        uint64_t handles = 0;           // 进程句柄/fd 数
        uint64_t background_flush_ns = 0, background_flushes = 0;
        uint64_t flush_mutex_wait_ns = 0, flush_mutex_hold_ns = 0;
        uint64_t compaction_mutex_wait_ns = 0, compaction_lock_hold_ns = 0;
        uint64_t immutable_publish_ns = 0;
        uint64_t flush_submitted = 0, flush_started = 0, flush_completed = 0;
        uint64_t compaction_submitted = 0, compaction_started = 0, compaction_completed = 0;
        uint64_t flush_queue_wait_ns = 0, compaction_queue_wait_ns = 0;
        uint64_t flush_task_run_ns = 0, compaction_task_run_ns = 0;
        uint64_t flush_queue_oldest_age_ns = 0, compaction_queue_oldest_age_ns = 0;
        uint64_t flush_inflight_oldest_age_ns = 0, compaction_inflight_oldest_age_ns = 0;
        size_t flush_inflight = 0, compaction_inflight = 0;
        lsm::WritePathStats write_path;
    };
    
    // 直方图窗口分位数：累计桶先做窗口差分；无样本、采样分母缺失或桶溢出均显式 unavailable。
    std::string HistogramWindowSummary(const lsm::LatencyHistogramSnapshot& before,
        const lsm::LatencyHistogramSnapshot& after) {
        lsm::LatencyHistogramSnapshot window;
        window.sampling_interval = after.sampling_interval;
        // 窗口差分跨越活跃负载，但两端必须是调用方在 producer 停止后取得的静止
        // histogram snapshot；否则桶与 count 的多个 relaxed 读取无法形成可靠分位。
        if (before.weakly_consistent || after.weakly_consistent ||
            !before.quiescent_snapshot || !after.quiescent_snapshot)
            return "status=unavailable reason=non_quiescent_endpoint";
        if (before.mixed_sampling_intervals || after.mixed_sampling_intervals ||
            before.sampling_interval == 0 ||
            before.sampling_interval != after.sampling_interval ||
            before.per_shard_sampling != after.per_shard_sampling)
            return "status=unavailable reason=mixed_or_incompatible_sampling";
        if (after.count < before.count || after.eligible_count < before.eligible_count)
            return "status=unavailable reason=counter_regression";
        for (size_t i = 0; i < window.buckets.size(); ++i)
            if (after.buckets[i] < before.buckets[i])
                return "status=unavailable reason=bucket_counter_regression";
        window.count = after.count - before.count;
        window.eligible_count = after.eligible_count - before.eligible_count;
        for (size_t i = 0; i < window.buckets.size(); ++i)
            window.buckets[i] = after.buckets[i] - before.buckets[i];
        if (after.count_overflow || before.count_overflow ||
            after.eligible_count_overflow || before.eligible_count_overflow ||
            after.buckets_overflow || before.buckets_overflow)
            return "status=unavailable reason=overflow";
        if (window.count > window.eligible_count)
            return "status=unavailable reason=sample_count_exceeds_eligible";
        if (window.count == 0 || window.eligible_count == 0)
            return "status=unavailable reason=no_samples";
        const auto p50 = window.PercentileBounds(50.0);
        const auto p95 = window.PercentileBounds(95.0);
        const auto p99 = window.PercentileBounds(99.0);
        if (!p50.available || !p95.available || !p99.available)
            return "status=unavailable reason=incomplete_buckets";
        std::ostringstream out;
        out << "status=available weak_window=1 samples=" << window.count
            << " eligible=" << window.eligible_count
            << " sample_every=" << window.sampling_interval
            << " p50_ns=" << p50.upper_bound_ns
            << " p95_ns=" << p95.upper_bound_ns
            << " p99_ns=" << p99.upper_bound_ns;
        return out.str();
    }

    // ---------------- 平台采样 ----------------
    // 功能: 取当前进程 RSS（字节）。失败返回 0（趋势判定自动跳过）。
    size_t ProcessRSS() {
#ifdef _WIN32
        PROCESS_MEMORY_COUNTERS pmc{};
        if (::GetProcessMemoryInfo(::GetCurrentProcess(), &pmc, sizeof(pmc))) {
            return static_cast<size_t>(pmc.WorkingSetSize);
        }
        return 0;
#else
        // Linux: /proc/self/statm 第二个字段 = resident 页数。
        std::ifstream f("/proc/self/statm");
        uint64_t size_pages = 0, rss_pages = 0;
        if (f >> size_pages >> rss_pages) {
            return static_cast<size_t>(rss_pages) * static_cast<size_t>(sysconf(_SC_PAGESIZE));
        }
        return 0;
#endif
    }

    // 功能: 取当前进程句柄数（Windows GetProcessHandleCount / Linux /proc/self/fd 计数）。
    uint64_t ProcessHandles() {
#ifdef _WIN32
        DWORD n = 0;
        if (::GetProcessHandleCount(::GetCurrentProcess(), &n)) return n;
        return 0;
#else
        uint64_t n = 0;
        if (DIR* d = ::opendir("/proc/self/fd")) {
            while (::readdir(d)) ++n;
            ::closedir(d);
            n = (n >= 2) ? n - 2 : 0;   // 扣除 "." 与 ".."
        }
        return n;
#endif
    }

    // ---------------- 句柄分类诊断（Linux） ----------------
    // 背景: 60s 冒烟档三轮均报 handles=LEAKING，但采样曲线振荡（有升有降），
    //   说明释放确实在发生，需区分「已删除文件仍被持有的在途句柄」与
    //   「存活文件真实堆积（compaction 跟不上 flush）」两种成因。
    // 做法: 逐 fd readlink，按目标文件名分类计数；"(deleted)" 后缀表示
    //   文件已 unlink 但 fd 未关（POSIX 合法，fd 关闭前 inode 不释放）。
    // 仅诊断输出，不参与 PASS/FAIL 判定；Windows 分支无此采样。
#ifndef _WIN32
    struct FdBreakdown {
        uint64_t sst_live = 0;      // 存活 SST 的读句柄
        uint64_t sst_deleted = 0;   // 已删除 SST 仍持有的句柄（在途释放）
        uint64_t wal_live = 0;      // 存活 WAL 句柄
        uint64_t wal_deleted = 0;   // 已删除 WAL 仍持有的句柄
        uint64_t other = 0;         // MANIFEST/LOCK/报告/采样 DIR 等
    };
    // 功能: 遍历 /proc/self/fd 并 readlink 分类。失败时各项为 0。
    FdBreakdown SampleFdBreakdown() {
        FdBreakdown b;
        DIR* d = ::opendir("/proc/self/fd");
        if (!d) return b;
        struct dirent* ent;
        char link[512];
        while ((ent = ::readdir(d)) != nullptr) {
            if (ent->d_name[0] == '.') continue;   // 跳过 "." 与 ".."
            std::string p = std::string("/proc/self/fd/") + ent->d_name;
            ssize_t n = ::readlink(p.c_str(), link, sizeof(link) - 1);
            if (n <= 0) continue;
            link[n] = '\0';
            const bool deleted = std::strstr(link, "(deleted)") != nullptr;
            if (std::strstr(link, ".sst")) {
                if (deleted) ++b.sst_deleted; else ++b.sst_live;
            } else if (std::strstr(link, "WAL-") || std::strstr(link, "wal.log")) {
                if (deleted) ++b.wal_deleted; else ++b.wal_live;
            } else {
                ++b.other;
            }
        }
        ::closedir(d);
        return b;
    }
#endif

    // ---------------- 确定性负载 ----------------
    // 功能: 由 (id, seq) 重建精确值：8 字节小端 seq + 'a'+(seq%26) 填充。
    // 长度按 seq%4 在 {vmin,2vmin,4vmin,vmax} 四档中选（不足 8 字节时钳到 8）。
    std::string MakeValue(uint64_t seq, const Config& cfg) {
        size_t tiers[4] = { cfg.vmin, cfg.vmin * 2, cfg.vmin * 4, cfg.vmax };
        size_t len = tiers[seq % 4];
        if (len < 8) len = 8;
        std::string v(len, static_cast<char>('a' + (seq % 26)));
        for (int i = 0; i < 8; ++i) v[i] = static_cast<char>((seq >> (8 * i)) & 0xFF);
        return v;
    }

    // 功能: 校验读到的值格式自洽（运行期读线程用；精确比对在静止态做）。
    // 写混排后值 = Put 值 + 0..n 个 Merge 值（每段都是 8 字节 seq 头 + 同字符
    // pad），只做粗校验（首段 seq 非零、总长 ≥ 8），精确值交给 VerifyAll。
    bool ValueWellFormed(const std::string& v) {
        if (v.size() < 8) return false;
        uint64_t seq = 0;
        for (int i = 0; i < 8; ++i) seq |= static_cast<uint64_t>(static_cast<unsigned char>(v[i])) << (8 * i);
        return seq != 0;
    }

    std::string MakeKey(uint64_t id) { return "k" + std::to_string(id); }

    // 写者线程体：op 序号 n → id = n*threads + t（模键空间回绕），
    // seq = n/keys + 1。操作类型按 n%8 确定性轮转（每键单写者，终值可重建）：
    //   0=Delete、1=Merge（追加 MakeValue(seq)）、其余=Put。跑满时长为止；
    //   失败计错并继续（错误数判定兜底）。
    void WriterBody(lsm::DB* db, const Config& cfg, int t,
                    std::chrono::steady_clock::time_point deadline,
                    std::atomic<uint64_t>* ops, std::atomic<uint64_t>* errors) {
        uint64_t n = 0;
        while (std::chrono::steady_clock::now() < deadline) {
            // 每 256 次操作查一次时钟，摊薄 steady_clock 开销。
            for (int batch = 0; batch < 256; ++batch, ++n) {
                uint64_t id = (n * static_cast<uint64_t>(cfg.threads) + static_cast<uint64_t>(t)) % cfg.keys;
                uint64_t seq = n / cfg.keys + 1;
                lsm::Status s;
                switch (n % 8) {
                    case 0: s = db->Delete(MakeKey(id)); break;
                    case 1: s = db->Merge(MakeKey(id), MakeValue(seq, cfg)); break;
                    default: s = db->Put(MakeKey(id), MakeValue(seq, cfg)); break;
                }
                if (!s.ok()) errors->fetch_add(1, std::memory_order_relaxed);
                ops->fetch_add(1, std::memory_order_relaxed);
            }
        }
    }

    // 读者线程体：xorshift 随机 id 点查。NotFound 合法（键尚未写入）；
    // 命中则校验值格式自洽。只读不写，不干扰写者的确定性终值。
    void ReaderBody(lsm::DB* db, const Config& cfg,
                    std::chrono::steady_clock::time_point deadline,
                    std::atomic<uint64_t>* ops, std::atomic<uint64_t>* errors) {
        uint64_t rng = 0x9E3779B97F4A7C15ull;
        std::string v;
        while (std::chrono::steady_clock::now() < deadline) {
            for (int batch = 0; batch < 256; ++batch) {
                rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17;
                uint64_t id = rng % cfg.keys;
                lsm::Status s = db->Get(MakeKey(id), &v);
                if (s.ok()) {
                    if (!ValueWellFormed(v)) errors->fetch_add(1, std::memory_order_relaxed);
                } else if (!s.IsNotFound()) {
                    errors->fetch_add(1, std::memory_order_relaxed);
                }
                ops->fetch_add(1, std::memory_order_relaxed);
            }
        }
    }

    // ---------------- 校验 ----------------
    // 功能: 静止态全量键校验。每键终值按写者确定性序列重建：
    //   写者 t 对键 id（id%threads==t）的访问序列是本地 n = l + m*keys
    //   （l = id/threads），每次访问的操作类型 = n%8（0=Delete、1=Merge、
    //   其余=Put）。终值从最后一次访问往回重建：
    //     · 遇到 Delete → 该键 NotFound（删除后无后续写）；
    //     · 遇到 Put → 终值 = MakeValue(该次 seq) + 其后（时间向后）所有
    //       Merge 按序追加（值完整且顺序）；
    //     · 遇 Merge 继续往回（收集追加串）。
    // 参数: per_thread_ops 各写者实际完成的操作数（运行期精确计数）。
    // 返回: 校验失败的键数（0 = 全对）。
    uint64_t VerifyAll(lsm::DB* db, const Config& cfg,
                       const std::vector<uint64_t>& per_thread_ops) {
        uint64_t bad = 0, checked = 0;
        std::string got;
        for (uint64_t id = 0; id < cfg.keys; ++id) {
            int t = static_cast<int>(id % cfg.threads);
            uint64_t l = id / cfg.threads;             // 键在写者 t 本地序中的下标
            uint64_t nt = per_thread_ops[t];
            lsm::Status s = db->Get(MakeKey(id), &got);
            if (nt <= l) {
                // 该写者还没轮到过这个键：必须 NotFound。
                if (!s.IsNotFound()) ++bad;
            } else {
                // 写者 t 对同键的访问间隔 = keys/threads（n*threads+t ≡ id mod keys）；
                // 最后一次访问的本地 n = l + m_max*stride。
                const uint64_t stride = cfg.keys / cfg.threads;
                const uint64_t m_max = (nt - 1 - l) / stride;
                bool want_not_found = false;
                bool have_value = false;
                std::string want;
                std::vector<std::string> appends;   // 时间向后的 Merge 追加串（收集时逆序）
                for (uint64_t m = m_max + 1; m-- > 0; ) {
                    const uint64_t n = l + m * stride;
                    const uint64_t seq = n / cfg.keys + 1;
                    const uint64_t kind = n % 8;
                    if (kind == 0) {          // Delete：删除后无后续写
                        want_not_found = true;
                        break;
                    }
                    if (kind == 1) {           // Merge：收集追加（稍后反转恢复时间序）
                        appends.push_back(MakeValue(seq, cfg));
                        continue;
                    }
                    // Put：终值 = 该次值 + 其后 Merge 按序追加
                    want = MakeValue(seq, cfg);
                    for (auto it = appends.rbegin(); it != appends.rend(); ++it)
                        want += *it;
                    have_value = true;
                    break;
                }
                if (want_not_found) {
                    if (!s.IsNotFound()) ++bad;
                } else if (!have_value) {
                    // 扫到开头都是 Merge：纯 Merge 链，终值 = 按时间序拼接。
                    std::string all;
                    for (auto it = appends.rbegin(); it != appends.rend(); ++it)
                        all += *it;
                    if (!s.ok() || got != all) ++bad;
                } else {
                    if (!s.ok() || got != want) ++bad;
                }
            }
            ++checked;
            if (checked % 200000 == 0) {
                std::printf("[verify] %llu/%llu keys, bad=%llu\n",
                            static_cast<unsigned long long>(checked),
                            static_cast<unsigned long long>(cfg.keys),
                            static_cast<unsigned long long>(bad));
            }
        }
        return bad;
    }

    // ---------------- 趋势判定 ----------------
    // 功能: 预热豁免后的 halves 均值对比。返回 true = 无持续增长。
    // 口径: 丢弃前 1/4 采样（预热），余下按时间对半分；
    //   后半均值 > 前半 × 1.20 且绝对增量 > floor → 判增长。
    bool TrendOK(const std::vector<Sample>& samples, bool rss_mode,
                 double ratio, uint64_t floor_bytes_or_handles,
                 double* first_avg, double* second_avg) {
        *first_avg = *second_avg = 0;
        size_t n = samples.size();
        if (n < 8) {
            // 采样太少（短档）不做趋势判定；均值仍按全样本给出供观察。
            double sum = 0;
            for (const auto& s : samples) sum += rss_mode ? static_cast<double>(s.rss_bytes) : static_cast<double>(s.handles);
            if (n > 0) *first_avg = *second_avg = sum / static_cast<double>(n);
            return true;
        }
        size_t warm = n / 4, mid = warm + (n - warm) / 2;
        double a = 0, b = 0;
        for (size_t i = warm; i < mid; ++i) a += rss_mode ? static_cast<double>(samples[i].rss_bytes) : static_cast<double>(samples[i].handles);
        for (size_t i = mid; i < n; ++i)   b += rss_mode ? static_cast<double>(samples[i].rss_bytes) : static_cast<double>(samples[i].handles);
        a /= static_cast<double>(mid - warm);
        b /= static_cast<double>(n - mid);
        *first_avg = a; *second_avg = b;
        if (b > a * ratio && b - a > static_cast<double>(floor_bytes_or_handles)) return false;
        return true;
    }

    void PrintUsage() {
        std::printf("usage: lsm_soak [--seconds N] [--keys N] [--threads N] [--read-pct N]\n"
                    "                [--vmin N] [--vmax N] [--sample-secs N] [--dir PATH]\n"
                    "                [--report PATH] [--sync] [--keep] [--profile]\n"
                    "                [--measure-write-path 0|1] [--sample-every N]\n");
    }

} // namespace

int main(int argc, char** argv) {
#ifdef _WIN32
    // 偶发段错误排查: 崩溃时落 minidump（见 CrashDumpFilter 注释）。
    ::SetUnhandledExceptionFilter(CrashDumpFilter);
#endif
    Config cfg;
    // ---------------- 参数解析 ----------------
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&](const char* name) -> const char* {
            if (i + 1 >= argc) { std::fprintf(stderr, "missing value for %s\n", name); std::exit(2); }
            return argv[++i];
        };
        if (a == "--seconds") {
            if (!ParseStrictInt(next("--seconds"), &cfg.seconds)) {
                std::fprintf(stderr, "--seconds must be a strict decimal integer\n"); return 2;
            }
        } else if (a == "--keys") {
            if (!ParseStrictU64(next("--keys"), &cfg.keys)) {
                std::fprintf(stderr, "--keys must be a strict unsigned decimal integer\n"); return 2;
            }
        } else if (a == "--threads") {
            if (!ParseStrictInt(next("--threads"), &cfg.threads)) {
                std::fprintf(stderr, "--threads must be a strict decimal integer\n"); return 2;
            }
        } else if (a == "--read-pct") {
            if (!ParseStrictInt(next("--read-pct"), &cfg.read_pct)) {
                std::fprintf(stderr, "--read-pct must be a strict decimal integer\n"); return 2;
            }
        } else if (a == "--vmin" || a == "--vmax") {
            uint64_t parsed = 0;
            if (!ParseStrictU64(next(a.c_str()), &parsed) ||
                parsed > static_cast<uint64_t>((std::numeric_limits<size_t>::max)())) {
                std::fprintf(stderr, "%s must be a valid size integer\n", a.c_str()); return 2;
            }
            if (a == "--vmin") cfg.vmin = static_cast<size_t>(parsed);
            else cfg.vmax = static_cast<size_t>(parsed);
        } else if (a == "--sample-secs") {
            if (!ParseStrictInt(next("--sample-secs"), &cfg.sample_secs)) {
                std::fprintf(stderr, "--sample-secs must be a strict decimal integer\n"); return 2;
            }
        }
        else if (a == "--dir")         cfg.dir = next("--dir");
        else if (a == "--report")      cfg.report = next("--report");
        else if (a == "--sync")        cfg.sync = true;
        else if (a == "--keep")        cfg.keep = true;
        else if (a == "--profile") {
            cfg.profile = true;
            if (!cfg.measure_write_path_explicit) cfg.measure_write_path = true;
        }
        else if (a == "--measure-write-path") {
            const std::string value = next("--measure-write-path");
            if (value != "0" && value != "1") {
                std::fprintf(stderr, "--measure-write-path must be 0 or 1\n"); return 2;
            }
            cfg.measure_write_path = value == "1";
            cfg.measure_write_path_explicit = true;
        }
        else if (a == "--sample-every") {
            uint64_t parsed = 0;
            if (!ParseStrictU64(next("--sample-every"), &parsed) || parsed > 1000000ull) {
                std::fprintf(stderr, "--sample-every must be in [0,1000000]\n"); return 2;
            }
            cfg.stats_sample_every = static_cast<uint32_t>(parsed);
        }
        else { std::fprintf(stderr, "unknown arg: %s\n", a.c_str()); PrintUsage(); return 2; }
    }
    if (cfg.seconds <= 0 || cfg.keys == 0 || cfg.keys > static_cast<uint64_t>((std::numeric_limits<size_t>::max)()) ||
        cfg.threads <= 0 || cfg.threads > 256 ||
        cfg.read_pct < 0 || cfg.read_pct > 100 || cfg.sample_secs <= 0 ||
        cfg.vmin < 8 || cfg.vmax < cfg.vmin) {
        std::fprintf(stderr, "invalid config\n"); PrintUsage(); return 2;
    }
    // The deterministic writer/verification mapping assumes each writer owns
    // exactly keys/threads keys and revisits them at that fixed stride.
    // Reject unsupported key-space shapes rather than silently mis-verifying
    // the final state (or dividing by a zero stride when keys < threads).
    const uint64_t writer_count = static_cast<uint64_t>(cfg.threads);
    if (cfg.keys < writer_count || cfg.keys % writer_count != 0) {
        std::fprintf(stderr,
            "invalid config: --keys must be >= --threads and divisible by --threads\n");
        PrintUsage();
        return 2;
    }
    if (!ReadEnvU64("LSM_SOAK_MIN_FLUSHES", &cfg.min_flushes_during_load)) {
        std::fprintf(stderr, "invalid LSM_SOAK_MIN_FLUSHES: expected unsigned integer\n");
        return 2;
    }
    if (!ReadEnvU64("LSM_SOAK_MIN_COMPACTIONS", &cfg.min_compactions)) {
        std::fprintf(stderr, "invalid LSM_SOAK_MIN_COMPACTIONS: expected unsigned integer\n");
        return 2;
    }
    // DB 目录必须由本次运行独占创建。显式 --dir 若已存在则拒绝接管，
    // 缺省目录则在系统临时目录下生成唯一子目录；不再启动时递归删除旧路径。
    std::filesystem::path soak_dir;
    std::error_code soak_dir_error;
    const bool created_soak_dir = cfg.dir.empty()
        ? bench::CreateUniqueTempDirectory("lsm_soak_db", &soak_dir, &soak_dir_error)
        : bench::CreateExclusiveDirectoryAtPath(cfg.dir, &soak_dir, &soak_dir_error);
    if (!created_soak_dir) {
        std::fprintf(stderr, "cannot exclusively create soak DB directory: %s\n",
            soak_dir_error ? soak_dir_error.message().c_str() : "directory already exists");
        return 2;
    }
    cfg.dir = soak_dir.string();
    bench::ScopedDirectoryCleanup soak_cleanup(soak_dir);
    if (cfg.keep) soak_cleanup.Release();

    // 报告双写：stdout + 可选文件。
    FILE* report = nullptr;
    if (!cfg.report.empty()) {
        report = std::fopen(cfg.report.c_str(), "w");
        if (!report) { std::fprintf(stderr, "cannot open report %s\n", cfg.report.c_str()); return 2; }
    }

    SoakLog(report, "[LSM-DIAGNOSTIC-META] schema=3 units=ns counters=window_delta validity=explicit unavailable=N/A timing=overlap-aware\n");
    SoakLog(report, "[soak] seconds=%d keys=%llu threads=%d read_pct=%d vmin=%zu vmax=%zu sync=%d "
        "profile=%d measure_write_path=%d sample_every=%u dir=%s\n",
        cfg.seconds, static_cast<unsigned long long>(cfg.keys), cfg.threads,
        cfg.read_pct, cfg.vmin, cfg.vmax, cfg.sync ? 1 : 0,
        cfg.profile ? 1 : 0, cfg.measure_write_path ? 1 : 0,
        cfg.stats_sample_every, cfg.dir.c_str());

    // ---------------- 开库 ----------------
    lsm::Options opt;
    opt.db_path = cfg.dir;
    opt.sync_wal = cfg.sync;
    opt.collect_write_path_stats = cfg.measure_write_path;
    opt.write_path_stats_sample_every = cfg.stats_sample_every;
    // 长稳档默认用引擎默认参数（生产口径）——soak 的目的是暴露默认配置
    // 在长时间运行下的资源行为。诊断开关（仅基准，不改库默认）：
    //   LSM_SOAK_COMPACT_THREADS / LSM_SOAK_FLUSH_THREADS 注入后台线程数，
    //   用于量化大规模持续写入下 compaction 消化能力（E.2 失控归因）。
    if (const char* e = std::getenv("LSM_SOAK_COMPACT_THREADS")) {
        int n = 0;
        if (!ParseStrictInt(e, &n) || n < 0 || n > 256) {
            SoakLog(report, "[soak] invalid LSM_SOAK_COMPACT_THREADS; expected integer in [0,256]\n");
            if (report) std::fclose(report);
            return 2;
        }
        if (n >= 1) { opt.compaction_threads = n; opt.max_parallel_compactions = n; }
    }
    if (const char* e = std::getenv("LSM_SOAK_FLUSH_THREADS")) {
        int n = 0;
        if (!ParseStrictInt(e, &n) || n < 0 || n > 256) {
            SoakLog(report, "[soak] invalid LSM_SOAK_FLUSH_THREADS; expected integer in [0,256]\n");
            if (report) std::fclose(report);
            return 2;
        }
        if (n >= 1) { opt.flush_threads = n; opt.parallel_flush_builders = n; }
    }
    if (!ReadEnvSize("LSM_SOAK_MEMTABLE_BYTES", &opt.memtable_bytes) ||
        !ReadEnvSize("LSM_SOAK_MEMTABLE_ENTRIES", &opt.memtable_entries)) {
        SoakLog(report, "[soak] invalid memtable override; values must be positive integers\n");
        if (report) std::fclose(report);
        return 2;
    }
    if (const char* e = std::getenv("LSM_SOAK_LEVEL0_TRIGGER")) {
        const char* end = e + std::strlen(e);
        int parsed = 0;
        const auto result = std::from_chars(e, end, parsed, 10);
        if (result.ec != std::errc{} || result.ptr != end || parsed < 2) {
            SoakLog(report, "[soak] invalid LSM_SOAK_LEVEL0_TRIGGER; expected integer >= 2\n");
            if (report) std::fclose(report);
            return 2;
        }
        opt.level0_trigger = parsed;
    }
    SoakLog(report,
        "[soak_config] flush_threads=%d parallel_flush_builders=%d "
        "compaction_threads=%d max_parallel_compactions=%d memtable_bytes=%zu "
        "memtable_entries=%zu level0_trigger=%d min_flushes_during_load=%llu min_compactions=%llu\n",
        opt.flush_threads, opt.parallel_flush_builders, opt.compaction_threads,
        opt.max_parallel_compactions, opt.memtable_bytes, opt.memtable_entries,
        opt.level0_trigger,
        static_cast<unsigned long long>(cfg.min_flushes_during_load),
        static_cast<unsigned long long>(cfg.min_compactions));
    std::unique_ptr<lsm::DB> db;
    try {
        db = std::make_unique<lsm::DB>(opt);
        const auto recovery = db->GetStats();
        SoakLog(report, "[recovery] available=%d total_ns=%llu manifest_ns=%llu wal_scan_ns=%llu wal_replay_ns=%llu wal_files=%llu wal_bytes=%llu wal_records_scanned=%llu wal_records_applied=%llu sst_files=%llu sst_bytes=%llu snapshot=weakly_consistent\n",
            recovery.recovery_metrics_available ? 1 : 0,
            static_cast<unsigned long long>(recovery.recovery_total_ns),
            static_cast<unsigned long long>(recovery.recovery_manifest_ns),
            static_cast<unsigned long long>(recovery.recovery_wal_scan_ns),
            static_cast<unsigned long long>(recovery.recovery_wal_replay_ns),
            static_cast<unsigned long long>(recovery.recovery_wal_files),
            static_cast<unsigned long long>(recovery.recovery_wal_bytes),
            static_cast<unsigned long long>(recovery.recovery_wal_records_scanned),
            static_cast<unsigned long long>(recovery.recovery_wal_records_applied),
            static_cast<unsigned long long>(recovery.recovery_sst_files),
            static_cast<unsigned long long>(recovery.recovery_sst_bytes));
        // 写混排（Put/Delete/Merge）需要 Merge 操作符（用户配置不持久化，
        // 重开校验段同样要重设）。
        db->SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
    } catch (const std::exception& e) {
        SoakLog(report, "[soak] open failed: %s\n", e.what());
        return 1;
    }

    // 以开库后的 quiescent 快照作为本次运行基线；最终 Compaction 覆盖门禁
    // 比较本次实际增量，不能把 DB 历史/恢复状态或调用成功当成归并证据。
    const lsm::Stats run_start_stats = db->GetStats(true);

    // ---------------- 负载 ----------------
    // 读线程数 = 写线程数 × read_pct / (100 - read_pct)（read_pct=100 时
    // 特殊处理为纯读 4 线程）；至少 0 个。读写线程各自独立计时跑满时长。
    int readers = (cfg.read_pct == 0) ? 0
                : (cfg.read_pct == 100) ? cfg.threads
                : std::max(1, cfg.threads * cfg.read_pct / std::max(1, 100 - cfg.read_pct));
    auto t_start = std::chrono::steady_clock::now();
    auto deadline = t_start + std::chrono::seconds(cfg.seconds);

    std::atomic<uint64_t> errors{ 0 };
    std::vector<std::atomic<uint64_t>> writer_ops(cfg.threads);
    for (auto& w : writer_ops) w.store(0);
    std::atomic<uint64_t> reader_ops{ 0 };

    std::vector<std::thread> workers;
    if (cfg.read_pct < 100) {
        for (int t = 0; t < cfg.threads; ++t) {
            workers.emplace_back([&, t] {
                // 每线程独立计数：WriterBody 内部 ops 即本线程操作数。
                WriterBody(db.get(), cfg, t, deadline, &writer_ops[t], &errors);
            });
        }
    }
    for (int r = 0; r < readers; ++r) {
        workers.emplace_back([&] { ReaderBody(db.get(), cfg, deadline, &reader_ops, &errors); });
    }

    // ---------------- 周期采样（主线程） ----------------
    std::vector<Sample> samples;
    SoakLog(report, "[soak] time_s write_entries gets flushes compactions imm/peak fq/cq rss_MiB handles\n");
    int sample_round = 0;
    while (std::chrono::steady_clock::now() < deadline) {
        const auto next_sample = std::min(deadline,
            std::chrono::steady_clock::now() + std::chrono::seconds(cfg.sample_secs));
        std::this_thread::sleep_until(next_sample);
        // 不在 deadline 之后再补采样；负载结束边界的计数另行立即捕获。
        if (std::chrono::steady_clock::now() >= deadline) break;
        ++sample_round;
        // 采样过程不得改变被测系统：不切换后台限速、不触发 Bloom 调参。
        // 这些操作会改变后台队列与 CPU/I/O 负载，破坏窗口间可比性。
        lsm::Stats st = db->GetStats();
        Sample s;
        s.elapsed_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_start).count();
        s.write_entries = st.puts; s.gets = st.gets; // Stats::puts 按已应用 batch entries 计数，包含 Put/Merge/Delete
        s.write_calls = st.write_calls; s.write_successes = st.write_successes;
        s.write_failures = st.write_failures;
        s.write_error_not_found = st.write_error_not_found;
        s.write_error_corruption = st.write_error_corruption;
        s.write_error_io = st.write_error_io;
        s.write_error_invalid_argument = st.write_error_invalid_argument;
        s.write_error_busy = st.write_error_busy;
        s.flushes = st.flushes; s.compactions = st.compactions;
        s.imm = st.immutable_memtables; s.imm_peak = st.immutable_memtables_peak;
        s.flush_q = st.flush_queued_tasks; s.compact_q = st.compaction_queued_tasks;
        s.flush_backlog = st.flush_backlog_depth;
        s.compact_backlog = st.compaction_backlog_depth;
        s.slowdowns = st.write_slowdowns; s.stops = st.write_stops;
        s.arena = st.memtable_arena_bytes;
        s.pending_bytes = st.pending_compaction_bytes;
        for (uint64_t b : st.level_bytes) s.level_bytes_total += b;
        s.rss_bytes = ProcessRSS();
        s.handles = ProcessHandles();
        s.background_flush_ns = st.write_path.background_flush_ns;
        s.background_flushes = st.write_path.background_flushes;
        s.flush_mutex_wait_ns = st.write_path.flush_mutex_wait_ns;
        s.flush_mutex_hold_ns = st.write_path.flush_mutex_hold_ns;
        s.compaction_mutex_wait_ns = st.write_path.compaction_mutex_wait_ns;
        s.immutable_publish_ns = st.write_path.immutable_publish_ns;
        s.compaction_lock_hold_ns = st.write_path.compaction_lock_hold_ns;
        s.write_path = st.write_path;
        s.flush_submitted = st.flush_tasks_submitted;
        s.flush_started = st.flush_tasks_started;
        s.flush_completed = st.scheduler_flush_tasks;
        s.compaction_submitted = st.compaction_tasks_submitted;
        s.compaction_started = st.compaction_tasks_started;
        s.compaction_completed = st.scheduler_compaction_tasks;
        s.flush_inflight = st.flush_tasks_inflight;
        s.compaction_inflight = st.compaction_tasks_inflight;
        s.flush_queue_wait_ns = st.flush_queue_wait_ns;
        s.compaction_queue_wait_ns = st.compaction_queue_wait_ns;
        s.flush_task_run_ns = st.flush_task_run_ns;
        s.compaction_task_run_ns = st.compaction_task_run_ns;
        s.flush_queue_oldest_age_ns = st.flush_queue_oldest_age_ns;
        s.compaction_queue_oldest_age_ns = st.compaction_queue_oldest_age_ns;
        s.flush_inflight_oldest_age_ns = st.flush_inflight_oldest_age_ns;
        s.compaction_inflight_oldest_age_ns = st.compaction_inflight_oldest_age_ns;
        samples.push_back(s);
        SoakLog(report, "[sample] %.0f %llu %llu %llu %llu %zu/%zu %zu/%zu %.1f %llu weak_snapshot=1\n",
            s.elapsed_s,
            static_cast<unsigned long long>(s.write_entries), static_cast<unsigned long long>(s.gets),
            static_cast<unsigned long long>(s.flushes), static_cast<unsigned long long>(s.compactions),
            s.imm, s.imm_peak, s.flush_q, s.compact_q,
            static_cast<double>(s.rss_bytes) / (1024.0 * 1024.0),
            static_cast<unsigned long long>(s.handles));
        // 诊断行：各层文件数（定位归并卡死的层分布）。
        {
            std::string lv;
            for (size_t i = 0; i < st.level_files.size(); ++i) {
                if (st.level_files[i] == 0) continue;
                lv += " L" + std::to_string(i) + "=" + std::to_string(st.level_files[i]);
            }
            SoakLog(report, "[levels]%s\n", lv.c_str());
        }
        if (cfg.profile) {
            const Sample empty{};
            const Sample& prev = samples.size() > 1 ? samples[samples.size() - 2] : empty;
            const double elapsed_delta = s.elapsed_s - prev.elapsed_s;
            if (elapsed_delta <= 0.0) {
                SoakLog(report, "[measurement_error] non-positive sample window: now=%.9f previous=%.9f\n",
                    s.elapsed_s, prev.elapsed_s);
                errors.fetch_add(1, std::memory_order_relaxed);
            }
            const double window_s = std::max(1.0e-9, elapsed_delta);
            bool counter_regression_seen = false;
            auto delta = [&](uint64_t now, uint64_t before) -> uint64_t {
                if (now < before) {
                    if (!counter_regression_seen) {
                        SoakLog(report, "[measurement_error] cumulative counter regressed\n");
                        errors.fetch_add(1, std::memory_order_relaxed);
                        counter_regression_seen = true;
                    }
                    return 0;
                }
                return now - before;
            };
            const uint64_t write_calls_delta = delta(s.write_calls, prev.write_calls);
            const uint64_t write_successes_delta = delta(s.write_successes, prev.write_successes);
            const uint64_t write_failures_delta = delta(s.write_failures, prev.write_failures);
            const uint64_t write_entries_delta = delta(s.write_entries, prev.write_entries);
            const uint64_t write_error_io_delta = delta(s.write_error_io, prev.write_error_io);
            const uint64_t write_error_corruption_delta =
                delta(s.write_error_corruption, prev.write_error_corruption);
            const uint64_t write_error_invalid_argument_delta =
                delta(s.write_error_invalid_argument, prev.write_error_invalid_argument);
            const uint64_t write_error_busy_delta = delta(s.write_error_busy, prev.write_error_busy);
            const uint64_t write_error_not_found_delta =
                delta(s.write_error_not_found, prev.write_error_not_found);
            const bool write_window_valid = !counter_regression_seen;
            SoakLog(report,
                "[write_outcomes] weak_snapshot=1 counter_window_valid=%d metrics_enabled=%d "
                "window_s=%.3f calls_delta=%llu success_delta=%llu "
                "failure_delta=%llu applied_write_entries_delta=%llu calls_per_s=%.2f success_requests_per_s=%.2f "
                "applied_write_entries_per_s=%.2f io_errors_delta=%llu corruption_errors_delta=%llu "
                "invalid_argument_errors_delta=%llu busy_errors_delta=%llu not_found_errors_delta=%llu\n",
                write_window_valid ? 1 : 0, cfg.measure_write_path ? 1 : 0, window_s,
                static_cast<unsigned long long>(write_calls_delta),
                static_cast<unsigned long long>(write_successes_delta),
                static_cast<unsigned long long>(write_failures_delta),
                static_cast<unsigned long long>(write_entries_delta),
                write_calls_delta / window_s, write_successes_delta / window_s,
                write_entries_delta / window_s,
                static_cast<unsigned long long>(write_error_io_delta),
                static_cast<unsigned long long>(write_error_corruption_delta),
                static_cast<unsigned long long>(write_error_invalid_argument_delta),
                static_cast<unsigned long long>(write_error_busy_delta),
                static_cast<unsigned long long>(write_error_not_found_delta));

            const uint64_t flush_wait_delta = delta(s.flush_mutex_wait_ns, prev.flush_mutex_wait_ns);
            // 这是 immutable 入队到进入读视图的累计延迟，不是 Publish 阶段自身耗时。
            const uint64_t immutable_enqueue_to_publish_delta =
                delta(s.immutable_publish_ns, prev.immutable_publish_ns);
            const uint64_t flush_hold_delta = delta(s.flush_mutex_hold_ns, prev.flush_mutex_hold_ns);
            const uint64_t compact_wait_delta =
                delta(s.compaction_mutex_wait_ns, prev.compaction_mutex_wait_ns);
            const uint64_t compact_hold_delta =
                delta(s.compaction_lock_hold_ns, prev.compaction_lock_hold_ns);
            const uint64_t bg_flush_ns_delta = delta(s.background_flush_ns, prev.background_flush_ns);
            const uint64_t bg_flush_count_delta = delta(s.background_flushes, prev.background_flushes);
            char bg_flush_avg_ms[32] = "unavailable";
            if (bg_flush_count_delta != 0) {
                std::snprintf(bg_flush_avg_ms, sizeof(bg_flush_avg_ms), "%.3f",
                    static_cast<double>(bg_flush_ns_delta) /
                        static_cast<double>(bg_flush_count_delta) / 1.0e6);
            }
            SoakLog(report, "[lock_latency] flush_wait %s\n",
                HistogramWindowSummary(prev.write_path.flush_mutex_wait_latency,
                    s.write_path.flush_mutex_wait_latency).c_str());
            SoakLog(report, "[lock_latency] flush_hold %s\n",
                HistogramWindowSummary(prev.write_path.flush_mutex_hold_latency,
                    s.write_path.flush_mutex_hold_latency).c_str());
            SoakLog(report, "[lock_latency] compaction_wait %s\n",
                HistogramWindowSummary(prev.write_path.compaction_mutex_wait_latency,
                    s.write_path.compaction_mutex_wait_latency).c_str());
            SoakLog(report, "[lock_latency] compaction_hold %s\n",
                HistogramWindowSummary(prev.write_path.compaction_mutex_hold_latency,
                    s.write_path.compaction_mutex_hold_latency).c_str());
            SoakLog(report,
                "[profile] weak_snapshot=1 flush_mu_wait_delta_ms=%.3f flush_mu_hold_delta_ms=%.3f "
                "compaction_mu_wait_delta_ms=%.3f compaction_lock_owned_hold_delta_ms=%.3f "
                "immutable_enqueue_to_publish_latency_sum_ms=%.3f background_flush_avg_ms=%s "
                "background_flushes_delta=%llu counter_window_valid=%d\n",
                static_cast<double>(flush_wait_delta) / 1.0e6,
                static_cast<double>(flush_hold_delta) / 1.0e6,
                static_cast<double>(compact_wait_delta) / 1.0e6,
                static_cast<double>(compact_hold_delta) / 1.0e6,
                static_cast<double>(immutable_enqueue_to_publish_delta) / 1.0e6,
                bg_flush_avg_ms,
                static_cast<unsigned long long>(bg_flush_count_delta),
                counter_regression_seen ? 0 : 1);

            const uint64_t flush_submitted_delta = delta(s.flush_submitted, prev.flush_submitted);
            const uint64_t flush_started_delta = delta(s.flush_started, prev.flush_started);
            const uint64_t flush_completed_delta = delta(s.flush_completed, prev.flush_completed);
            const uint64_t compact_submitted_delta = delta(s.compaction_submitted, prev.compaction_submitted);
            const uint64_t compact_started_delta = delta(s.compaction_started, prev.compaction_started);
            const uint64_t compact_completed_delta = delta(s.compaction_completed, prev.compaction_completed);
            const uint64_t flush_wait_window = delta(s.flush_queue_wait_ns, prev.flush_queue_wait_ns);
            const uint64_t compact_wait_window = delta(s.compaction_queue_wait_ns, prev.compaction_queue_wait_ns);
            char flush_mean_wait_ms[32] = "unavailable";
            if (flush_started_delta != 0) {
                std::snprintf(flush_mean_wait_ms, sizeof(flush_mean_wait_ms), "%.3f",
                    static_cast<double>(flush_wait_window) / flush_started_delta / 1.0e6);
            }
            char compact_mean_wait_ms[32] = "unavailable";
            if (compact_started_delta != 0) {
                std::snprintf(compact_mean_wait_ms, sizeof(compact_mean_wait_ms), "%.3f",
                    static_cast<double>(compact_wait_window) / compact_started_delta / 1.0e6);
            }
            const uint64_t flush_task_run_window = delta(s.flush_task_run_ns, prev.flush_task_run_ns);
            const uint64_t compact_task_run_window =
                delta(s.compaction_task_run_ns, prev.compaction_task_run_ns);
            const auto backlog_delta = [](size_t now, size_t before) -> long long {
                return static_cast<long long>(now) - static_cast<long long>(before);
            };
            // run_ns 是多个任务运行时间的累计和，任务并发区间会重叠；
            // 使用 aggregate_task_run_ms_delta，避免被误读成窗口墙钟耗时。
            SoakLog(report,
                "[queue] weak_snapshot=1 window_s=%.3f flush_queued=%zu flush_backlog=%zu backlog_delta=%lld inflight=%zu "
                "submitted_delta=%llu submit_rate_s=%.2f started_delta=%llu start_rate_s=%.2f "
                "completed_delta=%llu complete_rate_s=%.2f mean_wait_ms=%s "
                "oldest_queue_age_ms=%.3f oldest_inflight_age_ms=%.3f "
                "aggregate_task_run_ms_delta=%.3f counter_window_valid=%d\n",
                window_s, s.flush_q, s.flush_backlog,
                backlog_delta(s.flush_backlog, prev.flush_backlog), s.flush_inflight,
                static_cast<unsigned long long>(flush_submitted_delta),
                flush_submitted_delta / window_s,
                static_cast<unsigned long long>(flush_started_delta),
                flush_started_delta / window_s,
                static_cast<unsigned long long>(flush_completed_delta),
                flush_completed_delta / window_s, flush_mean_wait_ms,
                s.flush_queue_oldest_age_ns / 1.0e6, s.flush_inflight_oldest_age_ns / 1.0e6,
                static_cast<double>(flush_task_run_window) / 1.0e6,
                counter_regression_seen ? 0 : 1);
            SoakLog(report,
                "[compaction_queue] weak_snapshot=1 queued=%zu backlog=%zu backlog_delta=%lld inflight=%zu "
                "submitted_delta=%llu submit_rate_s=%.2f started_delta=%llu start_rate_s=%.2f "
                "completed_delta=%llu complete_rate_s=%.2f mean_wait_ms=%s "
                "oldest_queue_age_ms=%.3f oldest_inflight_age_ms=%.3f "
                "aggregate_task_run_ms_delta=%.3f counter_window_valid=%d\n",
                s.compact_q, s.compact_backlog,
                backlog_delta(s.compact_backlog, prev.compact_backlog), s.compaction_inflight,
                static_cast<unsigned long long>(compact_submitted_delta),
                compact_submitted_delta / window_s,
                static_cast<unsigned long long>(compact_started_delta),
                compact_started_delta / window_s,
                static_cast<unsigned long long>(compact_completed_delta),
                compact_completed_delta / window_s, compact_mean_wait_ms,
                s.compaction_queue_oldest_age_ns / 1.0e6,
                s.compaction_inflight_oldest_age_ns / 1.0e6,
                static_cast<double>(compact_task_run_window) / 1.0e6,
                counter_regression_seen ? 0 : 1);

            auto append_duration = [&](std::string* line, const char* name,
                const lsm::DurationSnapshot& now, const lsm::DurationSnapshot& before) {
                const bool calls_overflow = now.calls_overflow || before.calls_overflow;
                const bool eligible_calls_overflow =
                    now.eligible_calls_overflow || before.eligible_calls_overflow;
                const bool calls_monotonic = now.calls >= before.calls;
                const bool eligible_calls_monotonic =
                    now.eligible_calls >= before.eligible_calls;
                const uint64_t sampled_calls = (calls_overflow || !calls_monotonic)
                    ? 0 : now.calls - before.calls;
                const uint64_t eligible_calls = (eligible_calls_overflow || !eligible_calls_monotonic)
                    ? 0 : now.eligible_calls - before.eligible_calls;
                if (!calls_monotonic) (void)delta(now.calls, before.calls);
                if (!eligible_calls_monotonic) (void)delta(now.eligible_calls, before.eligible_calls);
                const bool total_ns_overflow =
                    now.total_ns_overflow || before.total_ns_overflow;
                const bool total_ns_monotonic = now.total_ns >= before.total_ns;
                // 饱和或回退都不能通过差分恢复真实窗口耗时；回退必须显式标为 unavailable。
                const uint64_t sampled_ns = (total_ns_overflow || !total_ns_monotonic)
                    ? 0 : now.total_ns - before.total_ns;
                if (!total_ns_monotonic) (void)delta(now.total_ns, before.total_ns);
                const bool counter_delta_valid =
                    calls_monotonic && eligible_calls_monotonic && total_ns_monotonic;
                lsm::DurationSnapshot window_snapshot;
                window_snapshot.total_ns = sampled_ns;
                window_snapshot.calls = sampled_calls;
                window_snapshot.eligible_calls = eligible_calls;
                window_snapshot.sampling_interval = now.sampling_interval;
                window_snapshot.total_ns_overflow = total_ns_overflow;
                window_snapshot.calls_overflow = now.calls_overflow || before.calls_overflow;
                window_snapshot.eligible_calls_overflow =
                    now.eligible_calls_overflow || before.eligible_calls_overflow;
                window_snapshot.per_shard_sampling = now.per_shard_sampling;
                window_snapshot.mixed_sampling_intervals =
                    now.mixed_sampling_intervals || before.mixed_sampling_intervals;
                const bool estimated_delta_available =
                    window_snapshot.EstimatedTotalNsAvailable();
                const bool estimated_delta_overflow = estimated_delta_available &&
                    window_snapshot.EstimatedTotalNsOverflowed();
                const uint64_t estimated_delta_ns = window_snapshot.EstimatedTotalNs();
                *line += " ";
                *line += name;
                *line += "_calls_delta=" + ((calls_overflow || !calls_monotonic)
                    ? std::string("unavailable") : std::to_string(sampled_calls));
                *line += " ";
                *line += name;
                *line += "_eligible_delta=" + ((eligible_calls_overflow || !eligible_calls_monotonic)
                    ? std::string("unavailable") : std::to_string(eligible_calls));
                *line += " ";
                *line += name;
                *line += "_calls_overflow=" + std::to_string(calls_overflow ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_eligible_count_overflow=" +
                    std::to_string(eligible_calls_overflow ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_sample_every=" + std::to_string(now.sampling_interval);
                *line += " ";
                *line += name;
                *line += "_sampling_scope=" +
                    std::string(now.per_shard_sampling ? "per_slot" : "legacy_or_unknown");
                *line += " ";
                *line += name;
                *line += "_mixed_sampling_intervals=" +
                    std::to_string(window_snapshot.mixed_sampling_intervals ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_counter_delta_valid=" +
                    std::to_string(counter_delta_valid ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_estimate_available=" +
                    std::to_string(estimated_delta_available ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_sampled_ms_delta=" +
                    ((total_ns_overflow || !counter_delta_valid)
                        ? std::string("unavailable")
                        : std::to_string(static_cast<double>(sampled_ns) / 1.0e6));
                *line += " ";
                *line += name;
                *line += "_sampled_avg_us=" +
                    ((!now.weakly_consistent && !before.weakly_consistent &&
                        counter_delta_valid && !calls_overflow && !total_ns_overflow && sampled_calls != 0)
                        ? std::to_string(static_cast<double>(sampled_ns) /
                            static_cast<double>(sampled_calls) / 1.0e3)
                        : std::string("unavailable"));
                *line += " ";
                *line += name;
                *line += "_total_ns_overflow=" + std::to_string(total_ns_overflow ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_cumulative_total_ns_overflow=" + std::to_string(now.total_ns_overflow ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_estimate_overflow=" + std::to_string(estimated_delta_overflow ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_ms_delta=" + ((!counter_delta_valid || !estimated_delta_available ||
                    total_ns_overflow || estimated_delta_overflow)
                    ? std::string("unavailable")
                    : std::to_string(static_cast<double>(estimated_delta_ns) / 1.0e6));
                const bool total_estimate_available = now.EstimatedTotalNsAvailable();
                const bool total_estimate_overflow = total_estimate_available &&
                    now.EstimatedTotalNsOverflowed();
                *line += " ";
                *line += name;
                *line += "_total_estimate_available=" +
                    std::to_string(total_estimate_available ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_total_estimate_overflow=" + std::to_string(total_estimate_overflow ? 1 : 0);
                *line += " ";
                *line += name;
                *line += "_total_ms=" + ((!total_estimate_available || now.total_ns_overflow ||
                    total_estimate_overflow)
                    ? std::string("unavailable")
                    : std::to_string(static_cast<double>(now.EstimatedTotalNs()) / 1.0e6));
            };
            const auto& p = s.write_path;
            const auto& q = prev.write_path;
            std::string write_line = "[write_path_phase] weak_snapshot=1 weak_window=1 timing_semantics=overlapping_components_not_additive=1";
            append_duration(&write_line, "capacity_wait", p.capacity_wait, q.capacity_wait);
            append_duration(&write_line, "write_lock_wait", p.write_lock_wait, q.write_lock_wait);
            append_duration(&write_line, "wal_append_inclusive", p.wal_append, q.wal_append);
            append_duration(&write_line, "memtable_lock_wait", p.memtable_lock_wait, q.memtable_lock_wait);
            append_duration(&write_line, "memtable_add", p.memtable_add, q.memtable_add);
            append_duration(&write_line, "rotation", p.rotation, q.rotation);
            write_line += " counter_window_valid=" +
                std::to_string(counter_regression_seen ? 0 : 1);
            SoakLog(report, "%s\n", write_line.c_str());

            std::string wal_line = "[wal_phase] weak_snapshot=1 weak_window=1 timing_semantics=overlapping_components_not_additive=1";
            append_duration(&wal_line, "encode", p.wal_encode, q.wal_encode);
            append_duration(&wal_line, "legacy_group_commit_wait", p.wal_group_commit_wait,
                q.wal_group_commit_wait);
            append_duration(&wal_line, "cas_leader_batch_wait", p.wal_cas_batch_wait,
                q.wal_cas_batch_wait);
            append_duration(&wal_line, "metadata_commit", p.wal_metadata_commit, q.wal_metadata_commit);
            wal_line += " mutex_wait_ms_delta=" + std::to_string(
                static_cast<double>(delta(p.wal_mutex_wait_ns, q.wal_mutex_wait_ns)) / 1.0e6);
            wal_line += " follower_cv_wait_ms_delta=" + std::to_string(
                static_cast<double>(delta(p.wal_queue_wait_ns, q.wal_queue_wait_ns)) / 1.0e6);
            wal_line += " ticket_order_wait_ms_delta=" + std::to_string(
                static_cast<double>(delta(p.wal_ticket_wait_ns, q.wal_ticket_wait_ns)) / 1.0e6);
            wal_line += " cas_batch_completion_wait_ms_delta_inclusive=" + std::to_string(
                static_cast<double>(delta(p.wal_cas_completion_wait_ns,
                    q.wal_cas_completion_wait_ns)) / 1.0e6);
            wal_line += " append_total_inclusive_ms_delta=" + std::to_string(
                static_cast<double>(delta(p.wal_append_ns, q.wal_append_ns)) / 1.0e6);
            wal_line += " append_io_ms_delta=" + std::to_string(
                static_cast<double>(delta(p.wal_append_io_ns, q.wal_append_io_ns)) / 1.0e6);
            wal_line += " append_io_calls_delta=" + std::to_string(delta(p.wal_append_io_calls, q.wal_append_io_calls));
            wal_line += " flush_to_os_ms_delta=" + std::to_string(
                static_cast<double>(delta(p.wal_flush_to_os_ns, q.wal_flush_to_os_ns)) / 1.0e6);
            wal_line += " flush_to_os_calls_delta=" + std::to_string(delta(p.wal_flush_to_os_calls, q.wal_flush_to_os_calls));
            wal_line += " durable_sync_ms_delta=" + std::to_string(
                static_cast<double>(delta(p.wal_sync_ns, q.wal_sync_ns)) / 1.0e6);
            wal_line += " sync_calls_delta=" + std::to_string(delta(p.wal_sync_calls, q.wal_sync_calls));
            wal_line += " batches_delta=" + std::to_string(delta(p.wal_batches, q.wal_batches));
            wal_line += " records_delta=" + std::to_string(delta(p.wal_records, q.wal_records));
            for (size_t i = 1; i < 9; ++i)
                wal_line += " batch_size_" + std::to_string(i) + "_delta=" +
                    std::to_string(delta(p.wal_batch_hist[i], q.wal_batch_hist[i]));
            wal_line += " counter_window_valid=" +
                std::to_string(counter_regression_seen ? 0 : 1);
            SoakLog(report, "%s\n", wal_line.c_str());

            std::string flush_line = "[flush_phase] weak_snapshot=1 weak_window=1 timing_semantics=aggregate_stage_work_not_wall_clock=1 stage_sum_not_total=1";
            append_duration(&flush_line, "builder_open", p.flush_builder_open, q.flush_builder_open);
            append_duration(&flush_line, "iterate_add", p.flush_iterate_add, q.flush_iterate_add);
            append_duration(&flush_line, "finish", p.flush_finish, q.flush_finish);
            append_duration(&flush_line, "file_sync", p.flush_file_sync, q.flush_file_sync);
            append_duration(&flush_line, "directory_sync", p.flush_directory_sync, q.flush_directory_sync);
            append_duration(&flush_line, "reader_open", p.flush_reader_open, q.flush_reader_open);
            append_duration(&flush_line, "manifest", p.flush_manifest_commit, q.flush_manifest_commit);
            append_duration(&flush_line, "publish", p.flush_publish, q.flush_publish);
            append_duration(&flush_line, "reclaim", p.flush_reclaim, q.flush_reclaim);
            flush_line += " counter_window_valid=" +
                std::to_string(counter_regression_seen ? 0 : 1);
            SoakLog(report, "%s\n", flush_line.c_str());

            std::string compact_line = "[compaction_phase] weak_snapshot=1 weak_window=1 timing_semantics=aggregate_stage_work_not_wall_clock=1 stage_sum_not_total=1";
            append_duration(&compact_line, "plan", p.compaction_plan, q.compaction_plan);
            append_duration(&compact_line, "prepare", p.compaction_prepare, q.compaction_prepare);
            append_duration(&compact_line, "run_task_inclusive", p.compaction_run, q.compaction_run);
            append_duration(&compact_line, "input_read", p.compaction_input_read, q.compaction_input_read);
            append_duration(&compact_line, "merge_pipeline_inclusive",
                p.compaction_merge_pipeline, q.compaction_merge_pipeline);
            append_duration(&compact_line, "output_open", p.compaction_output_open, q.compaction_output_open);
            append_duration(&compact_line, "output_build", p.compaction_output_build, q.compaction_output_build);
            append_duration(&compact_line, "output_finish", p.compaction_output_finish, q.compaction_output_finish);
            append_duration(&compact_line, "output_sync", p.compaction_output_sync, q.compaction_output_sync);
            append_duration(&compact_line, "commit_inclusive", p.compaction_commit, q.compaction_commit);
            append_duration(&compact_line, "directory_sync", p.compaction_directory_sync, q.compaction_directory_sync);
            append_duration(&compact_line, "reader_open", p.compaction_reader_open, q.compaction_reader_open);
            append_duration(&compact_line, "manifest", p.compaction_manifest_commit, q.compaction_manifest_commit);
            append_duration(&compact_line, "reclaim", p.compaction_reclaim, q.compaction_reclaim);
            compact_line += " counter_window_valid=" +
                std::to_string(counter_regression_seen ? 0 : 1);
            SoakLog(report, "%s\n", compact_line.c_str());

            // 周期采样来自并发 GetStats 弱一致快照：即使桶总数暂时与 count 相等，
            // 也不能把非静止快照的分位数标记为 available。最终 join 后的静止快照
            // 会在 latency_final 中提供可用分位数。
            const auto percentile_if_quiescent = [](
                const lsm::LatencyHistogramSnapshot& snapshot, double percentile) {
                return (!snapshot.weakly_consistent && snapshot.quiescent_snapshot)
                    ? snapshot.PercentileBounds(percentile)
                    : lsm::LatencyPercentileBounds{};
            };
            const auto write_p50 = percentile_if_quiescent(p.write_latency, 50);
            const auto write_p95 = percentile_if_quiescent(p.write_latency, 95);
            const auto write_p99 = percentile_if_quiescent(p.write_latency, 99);
            const auto flush_p95 = percentile_if_quiescent(p.flush_latency, 95);
            const auto build_p95 = percentile_if_quiescent(p.flush_build_latency, 95);
            const auto compact_p95 = percentile_if_quiescent(p.compaction_latency, 95);
            SoakLog(report,
                "[latency_cumulative] weak_snapshot=1 "
                "write_eligible=%llu write_sampled=%llu write_ratio=%.6f write_every=%u "
                "write_p50_us_approx=[%.3f,%.3f] write_p50_available=%d "
                "write_p95_us_approx=[%.3f,%.3f] write_p95_available=%d "
                "write_p99_us_approx=[%.3f,%.3f] write_p99_available=%d write_max_sampled_us=%.3f "
                "write_total_ns_overflow=%d write_count_overflow=%d write_buckets_overflow=%d "
                "write_eligible_count_overflow=%d write_ratio_available=%d "
                "write_sampling_scope=%s write_mixed_sampling_intervals=%d "
                "flush_eligible=%llu flush_sampled=%llu flush_ratio=%.6f flush_ratio_available=%d flush_every=%u "
                "flush_sampling_scope=%s flush_mixed_sampling_intervals=%d "
                "flush_p95_ms_approx=[%.3f,%.3f] flush_p95_available=%d flush_total_ns_overflow=%d "
                "flush_count_overflow=%d flush_buckets_overflow=%d flush_eligible_count_overflow=%d "
                "build_eligible=%llu build_sampled=%llu build_ratio=%.6f build_ratio_available=%d build_every=%u "
                "build_sampling_scope=%s build_mixed_sampling_intervals=%d "
                "build_p95_ms_approx=[%.3f,%.3f] build_p95_available=%d build_total_ns_overflow=%d "
                "build_count_overflow=%d build_buckets_overflow=%d build_eligible_count_overflow=%d "
                "compaction_eligible=%llu compaction_sampled=%llu compaction_ratio=%.6f compaction_ratio_available=%d "
                "compaction_every=%u compaction_sampling_scope=%s compaction_mixed_sampling_intervals=%d "
                "compaction_p95_ms_approx=[%.3f,%.3f] compaction_p95_available=%d "
                "compaction_total_ns_overflow=%d compaction_count_overflow=%d compaction_buckets_overflow=%d "
                "compaction_eligible_count_overflow=%d\n",
                static_cast<unsigned long long>(p.write_latency.eligible_count),
                static_cast<unsigned long long>(p.write_latency.count), p.write_latency.ObservedSamplingRatio(),
                p.write_latency.sampling_interval,
                write_p50.available ? write_p50.lower_bound_ns / 1000.0 : 0.0,
                write_p50.available ? write_p50.upper_bound_ns / 1000.0 : 0.0,
                write_p50.available ? 1 : 0,
                write_p95.available ? write_p95.lower_bound_ns / 1000.0 : 0.0,
                write_p95.available ? write_p95.upper_bound_ns / 1000.0 : 0.0,
                write_p95.available ? 1 : 0,
                write_p99.available ? write_p99.lower_bound_ns / 1000.0 : 0.0,
                write_p99.available ? write_p99.upper_bound_ns / 1000.0 : 0.0,
                write_p99.available ? 1 : 0,
                p.write_latency.max_ns / 1000.0,
                p.write_latency.total_ns_overflow ? 1 : 0,
                p.write_latency.count_overflow ? 1 : 0,
                p.write_latency.buckets_overflow ? 1 : 0,
                p.write_latency.eligible_count_overflow ? 1 : 0,
                p.write_latency.ObservedSamplingRatioAvailable() ? 1 : 0,
                p.write_latency.per_shard_sampling ? "per_slot" : "legacy_or_unknown",
                p.write_latency.mixed_sampling_intervals ? 1 : 0,
                static_cast<unsigned long long>(p.flush_latency.eligible_count),
                static_cast<unsigned long long>(p.flush_latency.count),
                p.flush_latency.ObservedSamplingRatio(),
                p.flush_latency.ObservedSamplingRatioAvailable() ? 1 : 0,
                p.flush_latency.sampling_interval,
                p.flush_latency.per_shard_sampling ? "per_slot" : "legacy_or_unknown",
                p.flush_latency.mixed_sampling_intervals ? 1 : 0,
                flush_p95.available ? flush_p95.lower_bound_ns / 1.0e6 : 0.0,
                flush_p95.available ? flush_p95.upper_bound_ns / 1.0e6 : 0.0,
                flush_p95.available ? 1 : 0,
                p.flush_latency.total_ns_overflow ? 1 : 0,
                p.flush_latency.count_overflow ? 1 : 0,
                p.flush_latency.buckets_overflow ? 1 : 0,
                p.flush_latency.eligible_count_overflow ? 1 : 0,
                static_cast<unsigned long long>(p.flush_build_latency.eligible_count),
                static_cast<unsigned long long>(p.flush_build_latency.count),
                p.flush_build_latency.ObservedSamplingRatio(),
                p.flush_build_latency.ObservedSamplingRatioAvailable() ? 1 : 0,
                p.flush_build_latency.sampling_interval,
                p.flush_build_latency.per_shard_sampling ? "per_slot" : "legacy_or_unknown",
                p.flush_build_latency.mixed_sampling_intervals ? 1 : 0,
                build_p95.available ? build_p95.lower_bound_ns / 1.0e6 : 0.0,
                build_p95.available ? build_p95.upper_bound_ns / 1.0e6 : 0.0,
                build_p95.available ? 1 : 0,
                p.flush_build_latency.total_ns_overflow ? 1 : 0,
                p.flush_build_latency.count_overflow ? 1 : 0,
                p.flush_build_latency.buckets_overflow ? 1 : 0,
                p.flush_build_latency.eligible_count_overflow ? 1 : 0,
                static_cast<unsigned long long>(p.compaction_latency.eligible_count),
                static_cast<unsigned long long>(p.compaction_latency.count),
                p.compaction_latency.ObservedSamplingRatio(),
                p.compaction_latency.ObservedSamplingRatioAvailable() ? 1 : 0,
                p.compaction_latency.sampling_interval,
                p.compaction_latency.per_shard_sampling ? "per_slot" : "legacy_or_unknown",
                p.compaction_latency.mixed_sampling_intervals ? 1 : 0,
                compact_p95.available ? compact_p95.lower_bound_ns / 1.0e6 : 0.0,
                compact_p95.available ? compact_p95.upper_bound_ns / 1.0e6 : 0.0,
                compact_p95.available ? 1 : 0,
                p.compaction_latency.total_ns_overflow ? 1 : 0,
                p.compaction_latency.count_overflow ? 1 : 0,
                p.compaction_latency.buckets_overflow ? 1 : 0,
                p.compaction_latency.eligible_count_overflow ? 1 : 0);
        }
#ifndef _WIN32
        // 句柄分类诊断行（不参与判定）：区分存活堆积 vs 已删在途。
        {
            FdBreakdown fb = SampleFdBreakdown();
            SoakLog(report, "[fd] sst_live=%llu sst_deleted=%llu wal_live=%llu wal_deleted=%llu other=%llu\n",
                static_cast<unsigned long long>(fb.sst_live),
                static_cast<unsigned long long>(fb.sst_deleted),
                static_cast<unsigned long long>(fb.wal_live),
                static_cast<unsigned long long>(fb.wal_deleted),
                static_cast<unsigned long long>(fb.other));
        }
#endif
        if (report) std::fflush(report);
    }
    // 在负载 deadline 处立即捕获 Flush 完成计数，不能等 worker join；
    // join 期间仍可能有负载触发的后台 Flush 完成，否则会被错算进负载窗口。
    const lsm::Stats load_end_stats = db->GetStats();
    for (auto& w : workers) w.join();

    uint64_t total_writes = 0;
    std::vector<uint64_t> per_thread(cfg.threads);
    for (int t = 0; t < cfg.threads; ++t) {
        per_thread[t] = writer_ops[t].load();
        total_writes += per_thread[t];
    }
    uint64_t total_reads = reader_ops.load();
    double wall = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_start).count();
    // 在显式收尾 Flush 之前读取计数，只统计持续负载实际完成的 Flush；
    // 末尾强制 Flush 不得冒充负载阶段覆盖。
    const uint64_t load_flushes = load_end_stats.flushes;
    const bool flush_coverage_ok = load_flushes >= cfg.min_flushes_during_load;
    SoakLog(report,
        "[soak] load_flush_coverage completed=%llu minimum_required=%llu status=%s snapshot=weakly_consistent\n",
        static_cast<unsigned long long>(load_flushes),
        static_cast<unsigned long long>(cfg.min_flushes_during_load),
        flush_coverage_ok ? "PASS" : "FAIL");
    if (!flush_coverage_ok) errors.fetch_add(1, std::memory_order_relaxed);
    SoakLog(report, "[soak] load done: writes=%llu reads=%llu wall=%.1fs write_ops/s=%.0f read_ops/s=%.0f errors=%llu\n",
        static_cast<unsigned long long>(total_writes), static_cast<unsigned long long>(total_reads),
        wall, static_cast<double>(total_writes) / wall, static_cast<double>(total_reads) / wall,
        static_cast<unsigned long long>(errors.load()));

    // ---------------- 静止态全量校验 ----------------
    // Flush 把尾部数据落盘（校验本身 memtable/SST 都能读，这里顺带走完整
    // flush 链路）；Compact 收敛层布局，让重启校验覆盖深层 SST。
    lsm::Status fs = db->Flush();
    lsm::Status cs = db->Compact();
    if (!fs.ok() || !cs.ok()) {
        SoakLog(report, "[soak] final flush/compact failed: %s / %s\n", fs.ToString().c_str(), cs.ToString().c_str());
        errors.fetch_add(1);
    }
    // 所有负载 worker 已 join，Flush/Compact 已返回；要求多个连续弱快照静止，
    // 再以 quiescent snapshot 复核，避免一次跨字段撕裂观察误判维护已排空。
    lsm::Stats run_end_stats;
    const bool pre_final_maintenance_quiescent =
        bench::WaitForMaintenanceIdle(*db, "lsm_soak final", &run_end_stats);
    const bool final_maintenance_quiescent =
        pre_final_maintenance_quiescent && bench::IsMaintenanceIdle(run_end_stats);
    SoakLog(report,
        "[soak] final_measurement_quiescence maintenance=%s stats_consistency=weakly_consistent status=%s "
        "flush_backlog=%zu flush_inflight=%zu compaction_backlog=%zu compaction_inflight=%zu "
        "pending_compaction_bytes=%llu flush_queue_oldest_age_ms=%.3f "
        "compaction_queue_oldest_age_ms=%.3f flush_inflight_oldest_age_ms=%.3f "
        "compaction_inflight_oldest_age_ms=%.3f immutable=%zu "
        "flush_submitted_started_completed=%llu/%llu/%llu "
        "compaction_submitted_started_completed=%llu/%llu/%llu\n",
        final_maintenance_quiescent ? "idle" : "not_idle_or_unverified",
        final_maintenance_quiescent ? "PASS" : "FAIL",
        run_end_stats.flush_backlog_depth, run_end_stats.flush_tasks_inflight,
        run_end_stats.compaction_backlog_depth, run_end_stats.compaction_tasks_inflight,
        static_cast<unsigned long long>(run_end_stats.pending_compaction_bytes),
        run_end_stats.flush_queue_oldest_age_ns / 1.0e6,
        run_end_stats.compaction_queue_oldest_age_ns / 1.0e6,
        run_end_stats.flush_inflight_oldest_age_ns / 1.0e6,
        run_end_stats.compaction_inflight_oldest_age_ns / 1.0e6,
        run_end_stats.immutable_memtables,
        static_cast<unsigned long long>(run_end_stats.flush_tasks_submitted),
        static_cast<unsigned long long>(run_end_stats.flush_tasks_started),
        static_cast<unsigned long long>(run_end_stats.scheduler_flush_tasks),
        static_cast<unsigned long long>(run_end_stats.compaction_tasks_submitted),
        static_cast<unsigned long long>(run_end_stats.compaction_tasks_started),
        static_cast<unsigned long long>(run_end_stats.scheduler_compaction_tasks));
    if (!final_maintenance_quiescent) errors.fetch_add(1, std::memory_order_relaxed);
    if (cfg.profile) {
        const auto emit_histogram = [&](const char* name,
            const lsm::LatencyHistogramSnapshot& before,
            const lsm::LatencyHistogramSnapshot& after) {
            const bool field_endpoints_quiescent =
                !before.weakly_consistent && before.quiescent_snapshot &&
                !after.weakly_consistent && after.quiescent_snapshot;
            const bool histogram_window_available =
                final_maintenance_quiescent && field_endpoints_quiescent;
            const std::string summary = histogram_window_available
                ? HistogramWindowSummary(before, after)
                : "status=unavailable reason=non_quiescent_endpoint_or_maintenance";
            SoakLog(report, "[latency_final] metric=%s snapshot=%s %s\n",
                name, field_endpoints_quiescent ? "quiescent" : "weakly_consistent",
                summary.c_str());
        };
        emit_histogram("write", run_start_stats.write_path.write_latency,
            run_end_stats.write_path.write_latency);
        emit_histogram("flush", run_start_stats.write_path.flush_latency,
            run_end_stats.write_path.flush_latency);
        emit_histogram("flush_build", run_start_stats.write_path.flush_build_latency,
            run_end_stats.write_path.flush_build_latency);
        // 该直方图统计 CompactLocked 调用耗时，包含可能的 no-op/drain 调用；
        // 它不是成功 Compaction 数。实际完成量以 compactions delta / 输出字节单独报告。
        emit_histogram("compaction_call", run_start_stats.write_path.compaction_latency,
            run_end_stats.write_path.compaction_latency);
        const uint64_t immutable_publish_delta =
            run_end_stats.write_path.immutable_publish_ns >= run_start_stats.write_path.immutable_publish_ns
            ? run_end_stats.write_path.immutable_publish_ns -
                run_start_stats.write_path.immutable_publish_ns : 0;
        const bool immutable_publish_monotonic =
            run_end_stats.write_path.immutable_publish_ns >= run_start_stats.write_path.immutable_publish_ns;
        const std::string immutable_publish_ms =
            final_maintenance_quiescent && immutable_publish_monotonic
            ? std::to_string(static_cast<double>(immutable_publish_delta) / 1.0e6)
            : "unavailable";
        // flushes 是成功发布的 immutable/SST 数；scheduler_flush_tasks 是调度器工单数。
        // 一个工单可发布多个 immutable，前台 DB::Flush 也可直接发布，因此二者不可相等比较。
        const bool flush_publish_monotonic = run_end_stats.flushes >= run_start_stats.flushes;
        const bool flush_scheduler_monotonic =
            run_end_stats.scheduler_flush_tasks >= run_start_stats.scheduler_flush_tasks;
        const uint64_t flush_published_delta = flush_publish_monotonic
            ? run_end_stats.flushes - run_start_stats.flushes : 0;
        const uint64_t flush_scheduler_completed_delta = flush_scheduler_monotonic
            ? run_end_stats.scheduler_flush_tasks - run_start_stats.scheduler_flush_tasks : 0;
        const std::string flush_published_value = flush_publish_monotonic
            ? std::to_string(flush_published_delta) : "unavailable";
        const std::string flush_scheduler_completed_value = flush_scheduler_monotonic
            ? std::to_string(flush_scheduler_completed_delta) : "unavailable";
        const std::string compaction_completed_value =
            run_end_stats.compactions >= run_start_stats.compactions
            ? std::to_string(run_end_stats.compactions - run_start_stats.compactions) : "unavailable";
        const std::string compaction_output_value =
            run_end_stats.compaction_output_bytes >= run_start_stats.compaction_output_bytes
            ? std::to_string(run_end_stats.compaction_output_bytes - run_start_stats.compaction_output_bytes)
            : "unavailable";
        SoakLog(report,
            "[profile_final] stats_consistency=weakly_consistent maintenance=%s "
            "immutable_enqueue_to_publish_latency_sum_ms=%s "
            "flush_published_delta=%s flush_scheduler_completed_delta=%s "
            "compaction_completed_delta=%s compaction_output_bytes_delta=%s\n",
            final_maintenance_quiescent ? "idle" : "not_idle_or_unverified",
            immutable_publish_ms.c_str(), flush_published_value.c_str(),
            flush_scheduler_completed_value.c_str(), compaction_completed_value.c_str(),
            compaction_output_value.c_str());
    }
    const uint64_t compactions_delta = run_end_stats.compactions >= run_start_stats.compactions
        ? run_end_stats.compactions - run_start_stats.compactions : 0;
    const uint64_t compaction_output_delta =
        run_end_stats.compaction_output_bytes >= run_start_stats.compaction_output_bytes
        ? run_end_stats.compaction_output_bytes - run_start_stats.compaction_output_bytes : 0;
    const uint64_t merge_eligible_delta =
        run_end_stats.write_path.compaction_merge_pipeline.eligible_calls >=
            run_start_stats.write_path.compaction_merge_pipeline.eligible_calls
        ? run_end_stats.write_path.compaction_merge_pipeline.eligible_calls -
            run_start_stats.write_path.compaction_merge_pipeline.eligible_calls : 0;
    const uint64_t output_build_eligible_delta =
        run_end_stats.write_path.compaction_output_build.eligible_calls >=
            run_start_stats.write_path.compaction_output_build.eligible_calls
        ? run_end_stats.write_path.compaction_output_build.eligible_calls -
            run_start_stats.write_path.compaction_output_build.eligible_calls : 0;
    const bool compaction_counter_monotonic =
        run_end_stats.compactions >= run_start_stats.compactions &&
        run_end_stats.compaction_output_bytes >= run_start_stats.compaction_output_bytes &&
        run_end_stats.write_path.compaction_merge_pipeline.eligible_calls >=
            run_start_stats.write_path.compaction_merge_pipeline.eligible_calls &&
        run_end_stats.write_path.compaction_output_build.eligible_calls >=
            run_start_stats.write_path.compaction_output_build.eligible_calls;
    const bool compaction_coverage_ok =
        compaction_counter_monotonic &&
        compactions_delta >= cfg.min_compactions &&
        (cfg.min_compactions == 0 || (compaction_output_delta > 0 &&
            merge_eligible_delta > 0 && output_build_eligible_delta > 0));
    SoakLog(report,
        "[soak] compaction_coverage completed=%llu minimum_required=%llu output_bytes_delta=%llu "
        "merge_eligible_delta=%llu output_build_eligible_delta=%llu status=%s\n",
        static_cast<unsigned long long>(compactions_delta),
        static_cast<unsigned long long>(cfg.min_compactions),
        static_cast<unsigned long long>(compaction_output_delta),
        static_cast<unsigned long long>(merge_eligible_delta),
        static_cast<unsigned long long>(output_build_eligible_delta),
        compaction_coverage_ok ? "PASS" : "FAIL");
    if (!compaction_coverage_ok) errors.fetch_add(1, std::memory_order_relaxed);
    uint64_t bad_live = VerifyAll(db.get(), cfg, per_thread);
    SoakLog(report, "[soak] live verify: keys=%llu bad=%llu\n",
        static_cast<unsigned long long>(cfg.keys), static_cast<unsigned long long>(bad_live));

    // ---------------- 静止态句柄观测（诊断） ----------------
    // 负载结束 + Flush/Compact 收敛后，句柄应回落至「存活 SST + 少量固定
    // 句柄」量级（几十）；若仍挂数百且 deleted 分量大 → 释放在途滞留；
    // 若存活 SST 分量本身就数百 → 文件真实堆积。仅供判读，不参与判定。
    SoakLog(report, "[soak] post-load handles=%llu\n",
        static_cast<unsigned long long>(ProcessHandles()));
#ifndef _WIN32
    {
        FdBreakdown fb = SampleFdBreakdown();
        SoakLog(report, "[fd-post] sst_live=%llu sst_deleted=%llu wal_live=%llu wal_deleted=%llu other=%llu\n",
            static_cast<unsigned long long>(fb.sst_live),
            static_cast<unsigned long long>(fb.sst_deleted),
            static_cast<unsigned long long>(fb.wal_live),
            static_cast<unsigned long long>(fb.wal_deleted),
            static_cast<unsigned long long>(fb.other));
    }
#endif

    // ---------------- 重启校验 ----------------
    db.reset();   // 析构：关后台线程、释放目录锁
    uint64_t bad_reopen = ~0ull;
    try {
        lsm::DB db2(opt);
        // 重开必须重设 MergeOperator（用户配置不持久化），否则 Merge 链无法合并。
        db2.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        bad_reopen = VerifyAll(&db2, cfg, per_thread);
        SoakLog(report, "[soak] reopen verify: keys=%llu bad=%llu\n",
            static_cast<unsigned long long>(cfg.keys), static_cast<unsigned long long>(bad_reopen));
    } catch (const std::exception& e) {
        SoakLog(report, "[soak] reopen failed: %s\n", e.what());
    }

    // ---------------- 趋势判定与总结 ----------------
    double rss_a = 0, rss_b = 0, h_a = 0, h_b = 0;
    bool rss_ok = TrendOK(samples, true, 1.20, 64ull * 1024 * 1024, &rss_a, &rss_b);
    bool h_ok = TrendOK(samples, false, 1.20, 64, &h_a, &h_b);
    bool pass = errors.load() == 0 && bad_live == 0 && bad_reopen == 0 &&
        rss_ok && h_ok && flush_coverage_ok && compaction_coverage_ok;

    SoakLog(report, "[soak] rss trend: first_half=%.1fMiB second_half=%.1fMiB -> %s\n",
        rss_a / (1024.0 * 1024.0), rss_b / (1024.0 * 1024.0), rss_ok ? "OK" : "GROWING");
    SoakLog(report, "[soak] handle trend: first_half=%.0f second_half=%.0f -> %s\n",
        h_a, h_b, h_ok ? "OK" : "LEAKING");
    // DoD E.2 归档：compaction backlog 峰值（排队深度）、immutable 峰值、
    // 待归并字节峰值、磁盘数据量峰值（空间放大观测）。
    {
        size_t cq_peak = 0, imm_peak = 0;
        uint64_t pending_peak = 0, bytes_peak = 0;
        for (const auto& s : samples) {
            cq_peak = (std::max)(cq_peak, s.compact_q);
            imm_peak = (std::max)(imm_peak, s.imm_peak);
            pending_peak = (std::max)(pending_peak, s.pending_bytes);
            bytes_peak = (std::max)(bytes_peak, s.level_bytes_total);
        }
        SoakLog(report, "[soak] peaks: compact_q=%zu imm=%zu pending_bytes=%llu sst_bytes=%.1fMiB\n",
            cq_peak, imm_peak, static_cast<unsigned long long>(pending_peak),
            static_cast<double>(bytes_peak) / (1024.0 * 1024.0));
    }
    SoakLog(report, "[soak] RESULT: %s (errors=%llu live_bad=%llu reopen_bad=%llu "
        "load_flushes=%llu min_flushes=%llu flush_coverage=%s compactions=%llu "
        "min_compactions=%llu compaction_output_bytes=%llu merge_eligible=%llu "
        "output_build_eligible=%llu compaction_coverage=%s rss=%s handles=%s)\n",
        pass ? "PASS" : "FAIL",
        static_cast<unsigned long long>(errors.load()),
        static_cast<unsigned long long>(bad_live),
        static_cast<unsigned long long>(bad_reopen),
        static_cast<unsigned long long>(load_flushes),
        static_cast<unsigned long long>(cfg.min_flushes_during_load),
        flush_coverage_ok ? "PASS" : "FAIL",
        static_cast<unsigned long long>(compactions_delta),
        static_cast<unsigned long long>(cfg.min_compactions),
        static_cast<unsigned long long>(compaction_output_delta),
        static_cast<unsigned long long>(merge_eligible_delta),
        static_cast<unsigned long long>(output_build_eligible_delta),
        compaction_coverage_ok ? "PASS" : "FAIL",
        rss_ok ? "OK" : "GROWING", h_ok ? "OK" : "LEAKING");

    if (report) std::fclose(report);
    return pass ? 0 : 1;
}