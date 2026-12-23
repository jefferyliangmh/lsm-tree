// ============================================================================
// 文件: benchmarks/bench_flush_breakdown.cpp
// 模块: flush 组件代理基准（非 DB 真实 flush 阶段分解）
// 职责: 在独立组件/裸文件上测量代理耗时；不代表 DB::Flush 的真实阶段——
//   ① memtable 迭代 + TableBuilder::Add（纯 CPU + 用户态缓冲）
//   ② TableBuilder::Finish（余量块 + Bloom + 索引 + footer + 文件 Sync）
//   ③ SyncDir（目录项持久化）
//   ④ TableReader::Open（重开读句柄）
//   ⑤ MANIFEST Append+Sync（模拟 LogAndApply 的日志持久化段）
// 每段独立报均值/最大值，仅用于组件微基准筛选；不得据此归因真实 DB flush 的阶段占比。
// 用法: lsm_bench_flush_breakdown [rounds=20] [entries=100000] [value_bytes=100]
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "lsm/env.h"
#include "lsm/memtable.h"
#include "lsm/options.h"
#include "lsm/sstable.h"

using Clock = std::chrono::steady_clock;
static double MsSince(Clock::time_point t) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t).count();
}

struct Acc {
    std::vector<double> v;
    bool Add(double x) {
        if (!(x > 0.0) || !std::isfinite(x)) return false;
        v.push_back(x);
        return true;
    }
    void Report(const char* name) {
        if (v.empty()) return;
        std::sort(v.begin(), v.end());
        const size_t n = v.size();
        double sum = 0.0;
        for (double x : v) sum += x;
        const double median = n % 2 ? v[n / 2] :
            (v[n / 2 - 1] + v[n / 2]) / 2.0;
        std::vector<double> deviations;
        deviations.reserve(n);
        for (double x : v) deviations.push_back(std::abs(x - median));
        std::sort(deviations.begin(), deviations.end());
        const size_t dn = deviations.size();
        const double mad = dn % 2 ? deviations[dn / 2] :
            (deviations[dn / 2 - 1] + deviations[dn / 2]) / 2.0;
        const double mean = sum / static_cast<double>(n);
        double variance = 0.0;
        for (double x : v) variance += (x - mean) * (x - mean);
        const double cv = mean == 0.0 ? 0.0 :
            std::sqrt(variance / static_cast<double>(n)) / std::abs(mean) * 100.0;
        std::printf("  %-22s n=%zu mean=%8.2fms median=%8.2fms MAD=%8.2fms CV=%6.2f%% max=%8.2fms\n",
            name, n, mean, median, mad, cv, v.back());
    }
};

int main(int argc, char** argv) {
    const int rounds = argc > 1 ? std::atoi(argv[1]) : 20;
    const int entries = argc > 2 ? std::atoi(argv[2]) : 100000;
    const int vbytes = argc > 3 ? std::atoi(argv[3]) : 100;
    if (rounds < 1 || rounds > 1000 || entries < 100 || entries > 1000000 ||
        vbytes < 1 || vbytes > 1024 * 1024) {
        std::fprintf(stderr, "usage: %s [rounds:1..1000] [entries:100..1000000] [value_bytes:1..1048576]\n", argv[0]);
        return 2;
    }
    namespace fs = std::filesystem;
    fs::path root;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_flush_breakdown", &root, &ec)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n", ec.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup temp_cleanup(root);

    lsm::Options opt;   // 库默认（写缓冲 64KiB、bloom 10bit、块 4KiB）
    const std::string val(static_cast<size_t>(vbytes), 'x');

    // 造一张有序 memtable（与 flush 输入同构：分片跳表全表迭代）。
    lsm::MemTable mem(lsm::MemTableType::kSkipList,
        lsm::MemTable::ComputeOptimalShards(opt));
    for (int i = 0; i < entries; ++i)
        mem.Add(static_cast<uint64_t>(i) + 1,
            "fb_" + std::to_string(i), val, lsm::ValueType::kValue);

    Acc build, drain, devsync, finish, syncdir, open, manifest;
    auto fs_default = lsm::FileSystem::Default();
    // 模拟 MANIFEST：独立追加文件，每轮 Append 一条 ~200B 记录 + Sync。
    const std::string mf_path = (root / "MANIFEST-sim").string();
    std::unique_ptr<lsm::WritableFile> mf;
    if (!fs_default->NewAppendableFile(mf_path, &mf).ok()) return 1;
    const std::string record(200, 'm');

    for (int r = 0; r < rounds; ++r) {
        const std::string path = (root / ("fb_" + std::to_string(r) + ".sst")).string();
        // ① 迭代 + Add
        auto t = Clock::now();
        auto builder = std::make_unique<lsm::TableBuilder>(path, opt);
        auto it = mem.NewIterator();
        while (it.Valid()) { builder->Add(it.Key(), it.Value()); it.Next(); }
        if (!build.Add(MsSince(t))) return 1;
        // ②a Finish 前排空用户态缓冲：Flush 只下发字节不落盘。
        // （TableBuilder 未暴露底层句柄，用同尺寸独立文件对照拆两段：
        //   这里先测 builder->Finish 全程，再用 ②b 的裸文件对照拆出
        //   排空 vs FlushFileBuffers 的占比。）
        t = Clock::now();
        if (!builder->Finish().ok()) return 1;
        if (!finish.Add(MsSince(t))) return 1;
        // ②b 裸文件对照：写等量字节（分 64KiB 块模拟缓冲下发）→ Flush 排空
        //   计时 → Sync 设备落盘计时。与 ② 的 SST 尺寸一致（近似）。
        {
            const std::string raw_path = (root / ("raw_" + std::to_string(r) + ".bin")).string();
            std::unique_ptr<lsm::WritableFile> raw;
            if (!fs_default->NewWritableFile(raw_path, &raw).ok()) return 1;
            const std::string chunk(64 * 1024, 'd');
            const size_t total = static_cast<size_t>(entries) * (vbytes + 40);
            for (size_t off = 0; off < total; off += chunk.size())
                if (!raw->Append(lsm::Slice(chunk.data(),
                    std::min(chunk.size(), total - off))).ok()) return 1;
            t = Clock::now();
            if (!raw->Flush().ok()) return 1;
            if (!drain.Add(MsSince(t))) return 1;
            t = Clock::now();
            if (!raw->Sync().ok()) return 1;
            if (!devsync.Add(MsSince(t))) return 1;
            raw.reset();
            if (!fs_default->DeleteFile(raw_path).ok()) return 1;
        }
        // ③ SyncDir
        t = Clock::now();
        if (!fs_default->SyncDir(root.string()).ok()) return 1;
        if (!syncdir.Add(MsSince(t))) return 1;
        // ④ Open reader
        t = Clock::now();
        auto reader = lsm::TableReader::Open(path, nullptr);
        if (!open.Add(MsSince(t))) return 1;
        if (!reader) return 1;
        // ⑤ MANIFEST Append+Sync
        t = Clock::now();
        if (!mf->Append(lsm::Slice(record)).ok() || !mf->Sync().ok()) return 1;
        if (!manifest.Add(MsSince(t))) return 1;
        reader.reset();
        builder.reset();
        if (!fs_default->DeleteFile(path).ok()) return 1;
    }
    std::printf("=== flush component proxy (NOT DB flush breakdown): rounds=%d entries=%d value=%dB ===\n",
        rounds, entries, vbytes);
    std::printf("NOTE: standalone component timings; not additive and not the DB transaction path.\n");
    build.Report("proxy.iter+Add");
    finish.Report("proxy.Finish(total)");
    drain.Report("proxy.raw drain(Flush)");
    devsync.Report("proxy.raw devSync");
    syncdir.Report("proxy.SyncDir");
    open.Report("proxy.Reader::Open");
    manifest.Report("proxy.MANIFEST App+Sync");
    mf.reset();
    fs::remove_all(root, ec);
    return 0;
}