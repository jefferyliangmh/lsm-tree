// ============================================================================
// 文件: benchmarks/bench_range_rt_read.cpp
// 模块: range tombstone 集中首文件导致的读放大量化（lsm_bench_range_rt_read）
// 职责: 构造「宽 DeleteRange 跨越多个 L1 输出文件」的场景，对比：
//   ① 基线（无 rt）：level 文件两两不相交 → 点查二分；
//   ② 宽 rt（rt 整体写首文件、首文件范围扩张 → 层重叠）→ 点查线性扫；
//   用命中读与未命中读吞吐的变化量化读放大。
// 用法: lsm_bench_range_rt_read [总条数=1000000] [值字节=100] [删除区间占比% 0-100=50] [读次数=总条数]
// 注意: 基准 DB 建在 --db 指定目录（默认 out/bench_range_rt_read），不写系统 Temp。
// ============================================================================
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>

#include "lsm/db.h"
#include "lsm/options.h"

using Clock = std::chrono::steady_clock;
static double Secs(Clock::time_point t) {
    return std::chrono::duration<double>(Clock::now() - t).count();
}

static std::string MakeKey(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%08d", i);
    return std::string(buf);
}
static std::string MakeMissKey(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "zzz%08d", i);
    return std::string(buf);
}

int main(int argc, char** argv) {
    const int total = argc > 1 ? std::atoi(argv[1]) : 1000000;
    const int val_size = argc > 2 ? std::atoi(argv[2]) : 100;
    const int del_frac = argc > 3 ? std::atoi(argv[3]) : 50;   // 删除中间 del_frac% 的 key
    const int reads = argc > 4 ? std::atoi(argv[4]) : total;
    const char* db_root = argc > 5 ? argv[5] : "out/bench_range_rt_read";
    if (total <= 0 || val_size <= 0 || del_frac < 0 || del_frac > 100 || reads <= 0) {
        std::fprintf(stderr, "usage: lsm_bench_range_rt_read [total] [val-size] [del-frac 0-100] [reads] [db-root]\n");
        return 2;
    }

    namespace fs = std::filesystem;
    const fs::path dir(db_root);
    fs::remove_all(dir);
    fs::create_directories(dir);

    lsm::Options opt;
    opt.db_path = dir.string();
    opt.level0_trigger = 1;   // 每个 L0 文件立即下沉，使数据尽快进入 leveled 层并拆成多文件
    lsm::DB db(opt);
    const std::string val(static_cast<size_t>(val_size), 'x');

    // 阶段 1：写 total 条并下沉到 leveled 层（多文件）。
    auto t0 = Clock::now();
    for (int i = 0; i < total; ++i) db.Put(MakeKey(i), val);
    double ws = Secs(t0);
    std::printf("写 %d 条: %.2fs (%.0f ops/s)\n", total, ws, total / ws);
    auto tc = Clock::now();
    db.Flush();     // 同步刷盘活跃 memtable（避免后台 flush 未完成导致 Compact 无活可干）
    db.Compact();   // 同步下沉到 leveled 层
    std::printf("Flush+Compact: %.2fs\n", Secs(tc));

    // 删除区间 [lo, hi)（user key 字典序；MakeKey 定长零填充保证数值序=字典序）。
    const int lo = total * (50 - del_frac / 2) / 100;   // 居中 del_frac%
    const int hi = total * (50 + del_frac / 2) / 100;

    auto print_levels = [&](const char* tag) {
        lsm::Stats st = db.GetStats();
        std::printf("%s 层文件数:", tag);
        for (size_t i = 0; i < st.level_files.size(); ++i)
            std::printf(" L%zu=%zu", i, st.level_files[i]);
        std::printf("  (compactions=%llu flushes=%llu)\n",
            (unsigned long long)st.compactions, (unsigned long long)st.flushes);
    };

    // 读取测量：命中读（key 在 [0, reads) 内，删除后自动落在存活区）+ 未命中读。
    auto measure = [&](const char* tag) {
        double hit_s = 0.0, miss_s = 0.0;
        int hit_ok = 0;
        {
            auto t = Clock::now();
            for (int i = 0; i < reads; ++i) {
                std::string got;
                if (db.Get(MakeKey(i % total), &got).ok()) ++hit_ok;
            }
            hit_s = Secs(t);
        }
        int miss_ok = 0;
        {
            auto t = Clock::now();
            for (int i = 0; i < reads; ++i) {
                std::string got;
                if (db.Get(MakeMissKey(i), &got).ok()) ++miss_ok;
            }
            miss_s = Secs(t);
        }
        std::printf("%s: 命中 %.0f ops/s (hit=%d) | 未命中 %.0f ops/s (wrong-hit=%d)\n",
            tag, reads / hit_s, hit_ok, reads / miss_s, miss_ok);
    };

    print_levels("[基线]");
    measure("[基线]");

    // 阶段 2：宽 DeleteRange 覆盖中间 del_frac%，下沉后 rt 集中首文件。
    auto t1 = Clock::now();
    db.DeleteRange(MakeKey(lo), MakeKey(hi));
    std::printf("DeleteRange [%s, %s): %.2fs\n", MakeKey(lo).c_str(), MakeKey(hi).c_str(), Secs(t1));
    db.Flush();     // 把 rt 从活跃 memtable 刷成 L0 meta-only SST
    auto t2 = Clock::now();
    db.Compact();   // 把 rt 合并进 leveled 层（rt 集中首文件）
    std::printf("Flush+Compact(after DeleteRange): %.2fs\n", Secs(t2));

    print_levels("[宽rt]");
    measure("[宽rt]");

    // 正确性抽查：删除区间的 key 应 NotFound（被 rt 遮蔽），存活区应命中。
    std::string got;
    lsm::Status del_status = db.Get(MakeKey((lo + hi) / 2), &got);
    lsm::Status alive_status = db.Get(MakeKey(0), &got);
    std::printf("正确性: 删除区中点 NotFound=%d | 存活区首 key 命中=%d\n",
        del_status.IsNotFound() ? 1 : 0, alive_status.ok() ? 1 : 0);

    fs::remove_all(dir);
    return 0;
}
