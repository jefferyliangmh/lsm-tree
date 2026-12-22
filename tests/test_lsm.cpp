// ============================================================================
// 文件: tests/test_lsm.cpp
// 模块: 主回归测试套件（lsm_test）
// 职责: 覆盖引擎全部核心功能面的正确性回归：Arena、MANIFEST 往返、
//       compaction 选择与执行、SuperVersion 生命周期、WAL 组提交/重置/恢复、
//       CRUD 与重启、并发压力与背压、模型对照随机操作，以及一整套
//       故障注入用例（I/O 失败必须可观察、不得静默吞数据）。
//
// 设计要点:
//   - 轻量断言宏 CHECK: 失败计数但不中断，单个用例可暴露多处问题；
//     RunTest 捕获异常并按用例计 OK/FAILED，最终按 failures 决定退出码。
//   - 故障注入用 test_support.h 的 FaultPlan + FaultInjectingFileSystem，
//     一次性触发指定操作点的 IOError，验证错误传播与恢复。
//   - 守护的核心不变量:
//     * 已确认写入（Put 返回 OK）在 flush 失败/重启后不得丢失；
//     * 损坏/缺失的 SST、MANIFEST、WAL 必须报错，绝不能伪装成 NotFound
//       或空版本被静默接受；
//     * compaction 不得丢弃未参与文件、不得在深层仍有数据时丢 tombstone；
//     * 背压 stop 后写者必须能继续推进（无死锁/滞留）。
//   - LSM_TEST_DB_ROOT 环境变量可指定测试数据根目录（原生文件系统）。
// 注意事项: 平台分支仅限临时目录选择；db 必须先析构再删目录。
// ============================================================================
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "lsm/arena.h"
#include "lsm/block_cache.h"
#include "lsm/compaction.h"
#include "lsm/crc32c.h"
#include "lsm/db.h"
#include "lsm/version.h"
#include "lsm/version_edit.h"
#include "lsm/version_set.h"
#include "lsm/wal.h"
#include "test_support.h"

#ifdef _WIN32
#include <windows.h>
#endif

static int failures = 0;    // 全局失败断言计数（决定进程退出码）
static int tests_run = 0;   // 已执行用例数
// 轻量断言：失败打印条件与行号并计数，不中断用例——一次运行暴露全部问题。
#define CHECK(cond) do { \
    if (!(cond)) { std::fprintf(stderr, "FAIL: %s (line %d)\n", #cond, __LINE__); ++failures; } \
} while (0)

// ★ Windows 上 remove_all 对已打开的文件会抛异常。
//   用 error_code 重载静默失败：测试结束后 OS 会清理 %TEMP% 下的残留。
//   Linux 上 unlink 对已打开的文件成功，无影响。
static void SafeRemoveAll(const std::string& path) {
    // 短重试吸收 Windows 句柄延迟释放/扫描器瞬态占用（EPERM）；
    // 最终失败只告警不抛（测试收尾非语义断言）。
    for (int attempt = 0; attempt < 5; ++attempt) {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
        if (!ec) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    if (ec) {
        std::fprintf(stderr, "[Cleanup] remove_all(%s) failed: %s\n",
            path.c_str(), ec.message().c_str());
    }
}

// 容错目录枚举：瞬态占用时短重试重建迭代器；最终失败返回空列表
//（调用方 CHECK 会如实报失败，而不是 EPERM 异常终止整个套件）。
static std::vector<std::filesystem::path> SafeListDir(const std::string& path) {
    for (int attempt = 0; attempt < 5; ++attempt) {
        std::vector<std::filesystem::path> out;
        std::error_code ec;
        auto it = std::filesystem::directory_iterator(path, ec);
        for (; !ec && it != std::filesystem::directory_iterator(); it.increment(ec))
            out.push_back(it->path());
        if (!ec) return out;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return {};
}

// 容错建目录：ec 版 + 短重试（瞬态占用吸收）。
static void SafeCreateDirs(const std::string& path) {
    for (int attempt = 0; attempt < 5; ++attempt) {
        std::error_code ec;
        std::filesystem::create_directories(path, ec);
        if (!ec) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}

// 容错删单文件：ec 版 + 短重试。
static void SafeRemoveFile(const std::filesystem::path& p) {
    for (int attempt = 0; attempt < 5; ++attempt) {
        std::error_code ec;
        std::filesystem::remove(p, ec);
        if (!ec) return;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}

// 功能: 生成并清空一个唯一的测试目录（lsm_prod_<n>）。
// 参数: n=用例专属后缀。 返回: 绝对路径。
// 注意: LSM_TEST_DB_ROOT 优先（可指向原生文件系统）；否则用系统临时目录。
//       平台分支仅限临时目录选择（库业务代码不允许 #ifdef）。
static std::string FreshPath(const char* n) {
    const char* configured_root = std::getenv("LSM_TEST_DB_ROOT");
    std::filesystem::path path;
    // 分支: 显式配置根目录 → 创建父目录（失败抛异常终止用例）。
    if (configured_root && *configured_root) {
        path = std::filesystem::path(configured_root) / (std::string("lsm_prod_") + n);
        std::error_code ec;
        std::filesystem::create_directories(path.parent_path(), ec);
        if (ec) throw std::runtime_error("cannot create test database root: " + ec.message());
    } else {
#ifdef _WIN32
        char tmp[MAX_PATH] = {};
        ::GetTempPathA(MAX_PATH, tmp);
        path = std::filesystem::path(tmp) / (std::string("lsm_prod_") + n);
#else
        path = std::filesystem::path("/tmp") / (std::string("lsm_prod_") + n);
#endif
    }
    SafeRemoveAll(path.string());
    return path.string();
}

// ============================================================================
// [1] Arena
// ============================================================================
// 验证意图: bump-pointer 分配器的基本契约——小块顺序推进（p2>p1）、
// 超大块（8000B，超过常规块尺寸）走独立分配、MemoryUsage 统计正确、
// Reset 后归零且可继续分配。守护 memtable 内存管理的基础不变量。
static void TestArena() {
    lsm::Arena a;
    char* p1 = a.Allocate(100);
    char* p2 = a.Allocate(200);
    CHECK(p1 && p2 && p2 > p1);
    char* big = a.Allocate(8000);
    CHECK(big != nullptr);
    CHECK(a.MemoryUsage() >= 8300);
    a.Reset();
    CHECK(a.MemoryUsage() == 0);
    char* p3 = a.Allocate(50);
    CHECK(p3 != nullptr);

    // 对齐分配只额外申请 align-1 字节，并统计实际的前置填充量。
    std::atomic<uint64_t> alignment_slack{ 0 };
    lsm::MemTableWriteMetrics metrics;
    metrics.arena_alignment_slack_bytes = &alignment_slack;
    char* aligned = a.AllocateAligned(128, 64, &metrics);
    CHECK(aligned != nullptr);
    if (aligned) CHECK(reinterpret_cast<uintptr_t>(aligned) % 64 == 0);
    CHECK(alignment_slack.load(std::memory_order_relaxed) <= 63);
    CHECK(a.AllocateAligned(0, 64, &metrics) == nullptr);
}

// ============================================================================
// [2] MANIFEST round-trip：用 DB 端到端验证
// ============================================================================
// 验证意图: VersionEdit 写入 MANIFEST → 关闭 → 重开回放的完整往返。
// 守护不变量: 重启后 VersionSet 恢复出相同的文件布局（L0 有 SST），
// 且全部键值可读、seq 计数一致。小阈值（100 条/1KiB SST）保证快速触发。
static void TestManifestRoundTrip() {
    lsm::Options opt;
    opt.db_path = FreshPath("manifest");
    opt.memtable_entries = 100;
    opt.max_file_size = 1024;
    opt.block_cache_capacity = 8 * 1024 * 1024;
    opt.block_cache_shard_bits = 2;

    uint64_t seq_after_flush = 0;
    {
        lsm::DB db(opt);
        // 循环: 写 20 条并 flush 成 SST，制造需要持久化的版本变更。
        for (int i = 0; i < 20; ++i)
            CHECK(db.Put("k" + std::to_string(i), "v" + std::to_string(i)).ok());
        CHECK(db.Flush().ok());
        seq_after_flush = db.GetStats().puts;
        CHECK(seq_after_flush == 20);
    }
    {
        // 重开: 走 MANIFEST 回放路径恢复 VersionSet。
        lsm::DB db(opt);
        auto st = db.GetStats();
        // L0 至少一个文件，数据完整
        CHECK(st.level_files.size() >= 1);
        CHECK(st.level_files[0] >= 1);

        std::string v;
        // 循环: 逐键校验值，确认回放后的文件元数据指向正确数据。
        for (int i = 0; i < 20; ++i) {
            CHECK(db.Get("k" + std::to_string(i), &v).ok());
            CHECK(v == "v" + std::to_string(i));
        }
    }
    SafeRemoveAll(opt.db_path);
}

// ============================================================================
// [3] Clean-cut expansion：只测 PickCompaction 逻辑，reader 传 nullptr
// ============================================================================
// 验证意图: L0 文件键区间互相重叠时，PickCompaction 必须把全部重叠文件
// 一起选入（clean-cut 扩展），否则归并输出会与未参与文件区间交叠，
// 破坏 Ln 层内不重叠不变量。构造 [a1,a3]/[a3,a5]/[a5,a7] 三个首尾相接
// 的 L0 文件（端点相等也算重叠），断言 1/2/3 号全部入选。
static void TestCleanCutExpansion() {
    lsm::Options opt;
    opt.level0_trigger = 2;

    lsm::Version v;
    v.levels.resize(2);

    auto IK = [](const char* k) {
        return lsm::MakeInternalKey(k, 1, lsm::ValueType::kValue);
        };
    std::string a1 = IK("a1"), a3 = IK("a3"),
        a5 = IK("a5"), a7 = IK("a7");

    lsm::VersionEdit::FileMeta m1{ 0, 1, a1, a3, 100 };
    lsm::VersionEdit::FileMeta m2{ 0, 2, a3, a5, 100 };
    lsm::VersionEdit::FileMeta m3{ 0, 3, a5, a7, 100 };

    v.AddFile(0, m1, nullptr);
    v.AddFile(0, m2, nullptr);
    v.AddFile(0, m3, nullptr);

    lsm::LeveledPolicy policy;
    auto inputs = policy.PickCompaction(v, opt);
    CHECK(!inputs.empty());

    auto& files = inputs[0].input_file_numbers;
    CHECK(std::find(files.begin(), files.end(), 1) != files.end());
    CHECK(std::find(files.begin(), files.end(), 2) != files.end());
    CHECK(std::find(files.begin(), files.end(), 3) != files.end());
}

// ============================================================================
// [4] SuperVersion 延迟释放
// ============================================================================
// 验证意图: 两个 VersionManager 各自安装的 SuperVersion 互不可见
//（读视图隔离）；GetReadView/Unref 引用配对正确。
static void TestVersionManagerIsolation() {
    lsm::VersionManager first;
    lsm::VersionManager second;

    auto* first_sv = new lsm::SuperVersion();
    first_sv->mutable_mem = std::make_shared<lsm::MemTable>();
    first_sv->mutable_mem->Add(1, "first", "value-1", lsm::ValueType::kValue);
    first.Install(first_sv);

    auto* second_sv = new lsm::SuperVersion();
    second_sv->mutable_mem = std::make_shared<lsm::MemTable>();
    second_sv->mutable_mem->Add(1, "second", "value-2", lsm::ValueType::kValue);
    second.Install(second_sv);

    auto* first_view = first.GetReadView();
    auto* second_view = second.GetReadView();
    CHECK(first_view->mutable_mem->Get("first", 10).found);
    CHECK(!first_view->mutable_mem->Get("second", 10).found);
    CHECK(second_view->mutable_mem->Get("second", 10).found);
    CHECK(!second_view->mutable_mem->Get("first", 10).found);
    first_view->Unref();
    second_view->Unref();
}

// 验证意图: 读线程持有旧 SuperVersion 期间，主线程连续 Install 新版本
// 并 PurgeObsolete——旧视图必须延迟到最后一个 Unref 后才释放，
// 读线程全程无崩溃、无读空。两个 VersionManager 并行，用来抓住
// 「hazard slot 做成进程级 static、两个库互相覆盖」的回归。
// Allocation failure while classifying obsolete views must preserve the
// complete pending queue. A later purge after the last reader releases the view
// must reclaim it exactly once.
static void TestRcuPurgeFailurePreservesPendingViews() {
    lsm::VersionManager vm;
    auto* old_view = vm.GetReadView();  // hold a reader reference to the initial view
    auto* next_view = new lsm::SuperVersion();
    vm.Install(next_view);              // old view moves to pending_free_
    CHECK(vm.PendingFreeCountForTesting() == 1);
    CHECK(old_view->RefCount() == 1);    // only this test reader remains

    lsm::VersionManager::FailNextPurgePreparationForTesting();
    vm.PurgeObsolete();
    CHECK(vm.PendingFreeCountForTesting() == 1);
    CHECK(old_view->RefCount() == 1);    // failed purge neither erased nor deleted it

    old_view->Unref();
    vm.PurgeObsolete();
    CHECK(vm.PendingFreeCountForTesting() == 0);
}

static void TestSuperVersionDeferredRelease() {
    constexpr int kReaders = 8;
    lsm::VersionManager managers[2];
    for (auto& vm : managers) {
        auto* sv = new lsm::SuperVersion();
        sv->mutable_mem = std::make_shared<lsm::MemTable>();
        sv->mutable_mem->Add(1, "k", "v0", lsm::ValueType::kValue);
        vm.Install(sv);
    }

    std::atomic<bool> stop{ false };
    std::atomic<int> reads{ 0 };
    std::vector<std::thread> readers;
    readers.reserve(kReaders);
    for (int t = 0; t < kReaders; ++t) {
        readers.emplace_back([&, t] {
            lsm::VersionManager& vm = managers[t & 1];
            while (!stop.load(std::memory_order_acquire)) {
                auto* sv = vm.GetReadView();
                auto r = sv->mutable_mem->Get("k", 100);
                if (r.found && !r.value.empty())
                    reads.fetch_add(1, std::memory_order_relaxed);
                sv->Unref();
            }
        });
    }

    while (reads.load(std::memory_order_acquire) == 0)
        std::this_thread::yield();
    for (int i = 0; i < 200; ++i) {
        for (auto& vm : managers) {
            auto* sv = new lsm::SuperVersion();
            sv->mutable_mem = std::make_shared<lsm::MemTable>();
            sv->mutable_mem->Add(1, "k", "v" + std::to_string(i),
                lsm::ValueType::kValue);
            vm.Install(sv);
            vm.PurgeObsolete();
        }
    }
    stop.store(true, std::memory_order_release);
    for (auto& th : readers) th.join();
    CHECK(reads.load() > 0);
    for (auto& vm : managers) vm.PurgeObsolete();
}

// ============================================================================
// [5] WAL GroupCommit
// ============================================================================
// 验证意图: leader/follower 组提交协议的正确性与聚合收益——
// 8 线程×2000 条并发 Append 后 Recover 必须一条不丢（16000 条），
// 且 batches < records（确实发生了批聚合，而非逐条刷盘）。
// 守护不变量: 每个写者的记录恰好落盘一次；票号发布后跟随者才返回。
static void TestWalGroupCommit() {
    std::string path = FreshPath("wal.log");
    {
        // 参数: sync=false（基准口径）、起始 seq=1、开启写路径统计。
        lsm::WAL wal(path, false, 1, true);
        constexpr int T = 8, N = 2000;   // 8 线程×2000 条：足以形成批聚合
        std::vector<std::thread> ts;
        // 循环: 每线程写独占键空间 k<t>_<i>，便于精确断言总数。
        for (int t = 0; t < T; ++t)
            ts.emplace_back([&, t] {
            for (int i = 0; i < N; ++i)
                wal.Append("k" + std::to_string(t) + "_" + std::to_string(i),
                    "v", lsm::RecordType::kValue);
                });
        for (auto& th : ts) th.join();
        auto recs = wal.Recover();
        CHECK(recs.size() == static_cast<size_t>(T * N));
        const auto write_stats = wal.GetWriteStats();
        CHECK(write_stats.records == static_cast<uint64_t>(T * N));
        CHECK(write_stats.batches > 0);
        // 关键断言: 批数 < 记录数 → 组提交确实把多条记录聚进同一批。
        CHECK(write_stats.batches < write_stats.records);
    }
    SafeRemoveAll(path);
}

// 验证意图: collect_write_path_stats=true 时各分段计数器确实被填充
//（WAL 记录数=写入次数 3：两 Put 一 Delete；append/IO/memtable 计时>0）。
// 守护诊断口径本身的可信度——基准报告依赖这些计数器。
static void TestWritePathDiagnostics() {
    const std::string path = FreshPath("write_path_diagnostics");
    lsm::Options opt;
    opt.db_path = path;
    opt.collect_write_path_stats = true;
    // 本测试只写入三条记录，却要求各阶段精确非零；显式全采样，
    // 避免默认 1/64 采样下某次运行恰好未抽中写请求。
    opt.write_path_stats_sample_every = 1;
    opt.memtable_entries = 100;
    {
        lsm::DB db(opt);
        CHECK(db.Put("write-a", "value-a").ok());
        CHECK(db.Put("write-b", "value-b").ok());
        CHECK(db.Delete("write-b").ok());
        const auto stats = db.GetStats();
        CHECK(stats.puts == 3);
        CHECK(stats.write_path.wal_records == 3);
        CHECK(stats.write_path.wal_batches > 0);
        // 在线 GetStats() 是弱一致快照，不应要求其外推总耗时可用；
        // 直接验证实际采集到的原始样本，估算总耗时只在静止快照中开放。
        CHECK(stats.write_path.wal_append.calls > 0);
        CHECK(stats.write_path.wal_append.total_ns > 0);
        CHECK(stats.write_path.wal_append_io_ns > 0);
        CHECK(stats.write_path.memtable_add.calls > 0);
        CHECK(stats.write_path.memtable_add.total_ns > 0);

        // 属性接口必须完整披露 WAL DurationSnapshot 的样本量和采样口径，
        // 不能只暴露实际样本耗时和而遗漏 eligible 分母/估算总量。
        std::string write_path_property;
        CHECK(db.GetProperty("lsm.write-path", &write_path_property).ok());
        CHECK(write_path_property.find("wal_group_commit_wait_eligible_calls=") != std::string::npos);
        CHECK(write_path_property.find("wal_group_commit_wait_sampling_interval=") != std::string::npos);
        CHECK(write_path_property.find("wal_group_commit_wait_estimated_total_ns=") != std::string::npos);
        CHECK(write_path_property.find("wal_encode_eligible_calls=") != std::string::npos);
        CHECK(write_path_property.find("wal_encode_sampling_interval=") != std::string::npos);
        CHECK(write_path_property.find("wal_encode_estimated_total_ns=") != std::string::npos);
        CHECK(write_path_property.find("wal_metadata_commit_eligible_calls=") != std::string::npos);
        CHECK(write_path_property.find("wal_metadata_commit_sampling_interval=") != std::string::npos);
        CHECK(write_path_property.find("wal_metadata_commit_estimated_total_ns=") != std::string::npos);
    }
    SafeRemoveAll(path);
}

// 验证意图: RetireGeneration 缺少预创建的新代际（null next）必须 fail-closed
// 且不改 WAL。写者并发 Append 时反复尝试，所有写入都必须保留，序列号连续；
// DB 生产轮转由 MANIFEST 代际事务完成，不调用该 standalone 入口。
static void TestWalResetDuringWrites() {
    std::string path = FreshPath("wal_reset.log");
    {
        lsm::WAL wal(path, false);
        constexpr int T = 4, N = 1000;
        std::atomic<int> append_failures{ 0 };
        std::atomic<int> reset_rejections{ 0 };
        std::atomic<int> ready{ 0 };
        std::atomic<bool> start{ false };
        std::vector<std::thread> writers;
        for (int t = 0; t < T; ++t) {
            writers.emplace_back([&, t] {
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire))
                    std::this_thread::yield();
                for (int i = 0; i < N; ++i) {
                    if (!wal.Append("k" + std::to_string(t) + "_" +
                        std::to_string(i), "v", lsm::RecordType::kValue).ok())
                        append_failures.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != T)
            std::this_thread::yield();
        start.store(true, std::memory_order_release);
        for (int i = 0; i < 20; ++i) {
            const lsm::Status status = wal.RetireGeneration(nullptr, nullptr);
            if (!status.ok() && status.code() == lsm::Code::kInvalidArgument)
                reset_rejections.fetch_add(1, std::memory_order_relaxed);
        }
        for (auto& writer : writers) writer.join();

        CHECK(append_failures.load(std::memory_order_relaxed) == 0);
        CHECK(reset_rejections.load(std::memory_order_relaxed) == 20);
        CHECK(wal.RetireGeneration(nullptr, nullptr).code() == lsm::Code::kInvalidArgument);
        CHECK(wal.Append("after", "reset", lsm::RecordType::kValue).ok());
        auto recs = wal.Recover();
        CHECK(recs.size() == static_cast<size_t>(T * N + 1));
        for (size_t i = 0; i < recs.size(); ++i)
            CHECK(recs[i].sequence == i + 1);
        if (!recs.empty()) {
            CHECK(recs.back().key == "after");
            CHECK(recs.back().value == "reset");
        }
    }
    SafeRemoveAll(path);
}

// CAS/MPSC writers racing a null-replacement RetireGeneration must retain every acknowledged record.
static void TestWalResetDuringCasWrites() {
    std::string path = FreshPath("wal_reset_cas.log");
    {
        lsm::WAL::Tuning tuning;
        tuning.cas_leader = true;
        lsm::WAL wal(path, false, 1, false, tuning);
        constexpr int T = 4, N = 600;
        std::atomic<int> append_failures{ 0 };
        std::atomic<int> reset_rejections{ 0 };
        std::atomic<int> ready{ 0 };
        std::atomic<bool> start{ false };
        std::vector<std::thread> writers;
        for (int t = 0; t < T; ++t) {
            writers.emplace_back([&, t] {
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire))
                    std::this_thread::yield();
                for (int i = 0; i < N; ++i) {
                    if (!wal.Append("cas_" + std::to_string(t) + "_" +
                        std::to_string(i), "v", lsm::RecordType::kValue).ok())
                        append_failures.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != T)
            std::this_thread::yield();
        start.store(true, std::memory_order_release);
        for (int i = 0; i < 12; ++i) {
            const lsm::Status status = wal.RetireGeneration(nullptr, nullptr);
            if (!status.ok() && status.code() == lsm::Code::kInvalidArgument)
                reset_rejections.fetch_add(1, std::memory_order_relaxed);
        }
        for (auto& writer : writers) writer.join();
        CHECK(append_failures.load(std::memory_order_relaxed) == 0);
        CHECK(reset_rejections.load(std::memory_order_relaxed) == 12);
        CHECK(wal.RetireGeneration(nullptr, nullptr).code() == lsm::Code::kInvalidArgument);
        CHECK(wal.Append("after", "reset", lsm::RecordType::kValue).ok());
        auto recs = wal.Recover();
        CHECK(recs.size() == static_cast<size_t>(T * N + 1));
        for (size_t i = 0; i < recs.size(); ++i)
            CHECK(recs[i].sequence == i + 1);
        if (!recs.empty()) {
            CHECK(recs.back().key == "after");
            CHECK(recs.back().value == "reset");
        }
    }
    SafeRemoveAll(path);
}

// 复现高并发同步 WAL + 1/64 统计采样下的 CAS leader 交接压力。
// 单条 Append 与 AppendBatch 并发运行；每个已入队节点都必须最终被 drain。
static void TestWalCasLeaderHandoffProgress() {
    constexpr int kRounds = 4;
    constexpr int kThreads = 8;
    constexpr int kWritesPerThread = 500;
    for (int round = 0; round < kRounds; ++round) {
        const std::string filename =
            "wal_cas_leader_handoff_" + std::to_string(round) + ".log";
        const std::string path = FreshPath(filename.c_str());
        {
            lsm::WAL::Tuning tuning;
            tuning.cas_leader = true;
            tuning.cas_batch_us = 10;
            tuning.cas_completion_spin_iterations = 4000;
            lsm::WAL wal(path, true, 1, true, tuning);
            std::atomic<int> ready{ 0 };
            std::atomic<int> append_failures{ 0 };
            std::atomic<bool> start{ false };
            std::vector<std::thread> writers;
            writers.reserve(kThreads);
            for (int t = 0; t < kThreads; ++t) {
                writers.emplace_back([&, t] {
                    ready.fetch_add(1, std::memory_order_release);
                    while (!start.load(std::memory_order_acquire))
                        std::this_thread::yield();
                    if ((t & 1) == 0) {
                        for (int i = 0; i < kWritesPerThread; ++i) {
                            const auto status = wal.Append(
                                "handoff_" + std::to_string(t) + "_" + std::to_string(i),
                                "value", lsm::RecordType::kValue, nullptr, false);
                            if (!status.ok()) {
                                append_failures.fetch_add(1, std::memory_order_relaxed);
                                break;
                            }
                        }
                    } else {
                        for (int base = 0; base < kWritesPerThread; base += 10) {
                            std::vector<lsm::WriteBatch::Entry> entries;
                            entries.reserve(10);
                            for (int i = 0; i < 10; ++i) {
                                const int index = base + i;
                                entries.push_back({ lsm::RecordType::kValue,
                                    "handoff_" + std::to_string(t) + "_" + std::to_string(index),
                                    "value" });
                            }
                            if (!wal.AppendBatch(entries, nullptr, false).ok()) {
                                append_failures.fetch_add(1, std::memory_order_relaxed);
                                break;
                            }
                        }
                    }
                });
            }
            while (ready.load(std::memory_order_acquire) != kThreads)
                std::this_thread::yield();
            start.store(true, std::memory_order_release);
            for (auto& writer : writers) writer.join();

            CHECK(append_failures.load(std::memory_order_relaxed) == 0);
            const auto records = wal.Recover();
            CHECK(records.size() == static_cast<size_t>(kThreads * kWritesPerThread));
            for (size_t i = 0; i < records.size(); ++i)
                CHECK(records[i].sequence == i + 1);
        }
        SafeRemoveAll(path);
    }
}

// CAS drain 使用 intrusive hold 链；同时覆盖超出 64KiB 的单条记录直接写入，
// 以及多记录 AppendBatch 跨 64KiB 批次边界的顺序与恢复。
static void TestWalCasLargeRecordsAndBatches() {
    const std::string path = FreshPath("wal_cas_large_batch.log");
    {
        lsm::WAL::Tuning tuning;
        tuning.cas_leader = true;
        lsm::WAL wal(path, false, 1, false, tuning);
        const std::string large_value(128u * 1024u, 'L');
        CHECK(wal.Append("oversized", large_value, lsm::RecordType::kValue).ok());

        std::vector<lsm::WriteBatch::Entry> entries;
        entries.reserve(24);
        for (int i = 0; i < 24; ++i) {
            entries.push_back({ lsm::RecordType::kValue,
                "batch_" + std::to_string(i), std::string(4096, static_cast<char>('a' + i)) });
        }
        uint64_t first_sequence = 0;
        CHECK(wal.AppendBatch(entries, &first_sequence).ok());
        CHECK(first_sequence == 2);

        const auto records = wal.Recover();
        CHECK(records.size() == 25);
        if (records.size() == 25) {
            CHECK(records[0].sequence == 1);
            CHECK(records[0].key == "oversized");
            CHECK(records[0].value == large_value);
            for (size_t i = 0; i < entries.size(); ++i) {
                CHECK(records[i + 1].sequence == first_sequence + i);
                CHECK(records[i + 1].key == entries[i].key);
                CHECK(records[i + 1].value == entries[i].value);
            }
        }
    }
    SafeRemoveAll(path);
}

// ============================================================================
// [6] CRUD + 重启恢复
// ============================================================================
// 验证意图: Put/Delete/Get 基本语义 + tombstone 跨重启生效。
// 守护不变量: 删除的键（k100）在 flush 与重启后仍 NotFound，
// 其余 499 键值完整。500 条/200 阈值触发多次轮转，覆盖多 SST 布局。
static void TestCrudAndRestart() {
    lsm::Options opt;
    opt.db_path = FreshPath("crud");
    opt.memtable_entries = 200;
    opt.max_file_size = 4 * 1024;
    opt.block_cache_capacity = 16 * 1024 * 1024;
    {
        lsm::DB db(opt);
        // 循环: 写 500 键（跨多个 memtable 代际）。
        for (int i = 0; i < 500; ++i)
            CHECK(db.Put("k" + std::to_string(i), "v" + std::to_string(i)).ok());
        CHECK(db.Delete("k100").ok());
        std::string v;
        CHECK(db.Get("k100", &v).IsNotFound());
        CHECK(db.Flush().ok());
    }
    {
        // 重开校验: tombstone 必须压制旧值，其余键值不变。
        lsm::DB db(opt);
        std::string v;
        for (int i = 0; i < 500; ++i) {
            if (i == 100) CHECK(db.Get("k100", &v).IsNotFound());
            else {
                CHECK(db.Get("k" + std::to_string(i), &v).ok());
                CHECK(v == "v" + std::to_string(i));
            }
        }
    }
    SafeRemoveAll(opt.db_path);
}

// ============================================================================
// [7] Compaction 保留未参与文件
// ============================================================================
// 验证意图: compaction 只替换参与归并的文件，未参与文件必须原样保留。
// 守护不变量: 手动 Compact 后 300 键全部可读——若 VersionEdit 误删
// 未参与文件会立即丢键。小阈值（50 条/4KiB/L1 32KiB）制造多层布局。
static void TestCompactionPreservesUninvolved() {
    lsm::Options opt;
    opt.db_path = FreshPath("compact");
    opt.memtable_entries = 50;
    opt.level0_trigger = 2;
    opt.max_file_size = 4 * 1024;
    opt.max_bytes_for_level_base = 32 * 1024;
    opt.block_cache_capacity = 16 * 1024 * 1024;

    {
        lsm::DB db(opt);
        for (int i = 0; i < 300; ++i)
            CHECK(db.Put("k" + std::to_string(i), std::string(32, 'x')).ok());
        CHECK(db.Flush().ok());
        CHECK(db.Compact().ok());

        auto st = db.GetStats();
        std::printf("  compact: level files =");
        for (auto n : st.level_files) std::printf(" %zu", n);
        std::printf("\n");

        std::string v;
        for (int i = 0; i < 300; ++i)
            CHECK(db.Get("k" + std::to_string(i), &v).ok());
    }
    SafeRemoveAll(opt.db_path);
}

// ============================================================================
// [8] 并发压力
// ============================================================================
// 验证意图: 4 写者+4 读者同池并发、同键覆盖写（键域仅 300）——
// 高频轮转/flush/compaction 与读写交错下引擎不崩溃、计数不丢。
// 本用例只断言操作计数（值被并发覆盖，无法断言具体内容；
// 精确值校验由 backpressure/model 用例负责）。
static void TestConcurrentStress() {
    lsm::Options opt;
    opt.db_path = FreshPath("stress");
    opt.memtable_entries = 500;
    opt.max_file_size = 4 * 1024;
    opt.block_cache_capacity = 32 * 1024 * 1024;

    {
        lsm::DB db(opt);
        constexpr int W = 4, R = 4, OPS = 4000;   // 4 写+4 读，各 4000 次
        std::vector<std::thread> ts;
        // 循环: 写线程随机覆盖 300 键域（制造同键多版本竞争）。
        for (int t = 0; t < W; ++t)
            ts.emplace_back([&, t] {
            std::mt19937 rng(t);
            for (int i = 0; i < OPS; ++i)
                db.Put("k" + std::to_string(rng() % 300), "v" + std::to_string(i));
                });
        // 循环: 读线程随机读同一键域（可能 NotFound，不作值断言）。
        // t 必须按值捕获（与写线程同款 [&, t]）：它是 for 循环体内的局部变量，
        // 每轮迭代结束即出作用域；按引用捕获会让线程体读到已失效的栈槽——
        // Linux ASan 实测 stack-use-after-scope（test_lsm.cpp:472），
        // 且即使栈未被毒化也可能读到被复用的脏值导致 rng 种子不确定。
        for (int t = 0; t < R; ++t)
            ts.emplace_back([&, t] {
            std::mt19937 rng(100 + t);
            std::string v;
            for (int i = 0; i < OPS; ++i)
                db.Get("k" + std::to_string(rng() % 300), &v);
                });
        for (auto& th : ts) th.join();

        auto st = db.GetStats();
        std::printf("  stress: puts=%llu gets=%llu flushes=%llu compactions=%llu\n",
            (unsigned long long)st.puts, (unsigned long long)st.gets,
            (unsigned long long)st.flushes, (unsigned long long)st.compactions);
        CHECK(st.puts >= static_cast<uint64_t>(W * OPS));
        CHECK(st.gets >= static_cast<uint64_t>(R * OPS));
    }   // ← db 先析构

    SafeRemoveAll(opt.db_path);   // ← 再删目录
}

// ============================================================================
// [9] Leveled Compaction 多层
// ============================================================================
// 验证意图: 极端背压条件下（immutable 1 个即 slowdown、2 个即 stop）
// 8 线程并发写必须全部完成且 write_stops>0（确实触发过停写），
// 停写后能恢复推进——守护"背压不死锁、不丢写"的不变量。
// 重启后 8000 键逐条精确校验（键空间按线程隔离）。
static void TestConcurrentWriterBackpressureMakesProgress() {
    lsm::Options opt;
    opt.db_path = FreshPath("writer_backpressure_progress");
    // 极小阈值组：128 条/64KiB 轮转 + 1ms 后台周期，强制频繁触发背压。
    opt.memtable_entries = 128;
    opt.memtable_bytes = 64 * 1024;
    opt.immutable_slowdown_threshold = 1;
    opt.immutable_stop_threshold = 2;
    opt.write_slowdown_delay_ms = 1;
    opt.bg_interval_ms = 1;
    opt.level0_trigger = 4;
    opt.max_file_size = 8 * 1024;
    opt.max_bytes_for_level_base = 64 * 1024;

    constexpr int thread_count = 8;
    constexpr int operations_per_thread = 1000;
    std::atomic<bool> start{ false };
    std::atomic<int> errors{ 0 };
    {
        lsm::DB db(opt);
        std::vector<std::thread> writers;
        writers.reserve(thread_count);
        // 循环: 创建写线程，start 闸门齐跑；键 writer_<t>_<i> 线程隔离。
        for (int thread = 0; thread < thread_count; ++thread) {
            writers.emplace_back([&, thread] {
                while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                for (int i = 0; i < operations_per_thread; ++i) {
                    const std::string key = "writer_" + std::to_string(thread) + "_" + std::to_string(i);
                    const std::string value = std::to_string(thread) + ":" + std::to_string(i);
                    if (!db.Put(key, value).ok()) errors.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        start.store(true, std::memory_order_release);
        for (auto& writer : writers) writer.join();

        const auto stats = db.GetStats();
        CHECK(errors.load(std::memory_order_relaxed) == 0);
        CHECK(stats.puts == static_cast<uint64_t>(thread_count * operations_per_thread));
        // 关键断言: 确实发生过停写（否则本用例没测到背压路径）。
        CHECK(stats.write_stops > 0);
        CHECK(db.Flush().ok());

        std::string value;
        // 双层循环: 8000 键逐条精确校验（停写期间不得丢任何一条）。
        for (int thread = 0; thread < thread_count; ++thread) {
            for (int i = 0; i < operations_per_thread; ++i) {
                const std::string key = "writer_" + std::to_string(thread) + "_" + std::to_string(i);
                const std::string expected = std::to_string(thread) + ":" + std::to_string(i);
                const auto status = db.Get(key, &value);
                CHECK(status.ok());
                if (status.ok()) CHECK(value == expected);
            }
        }
    }
    {
        // 重启后再验一遍：背压期间的写入必须全部持久化。
        lsm::DB db(opt);
        std::string value;
        for (int thread = 0; thread < thread_count; ++thread) {
            for (int i = 0; i < operations_per_thread; ++i) {
                const std::string key = "writer_" + std::to_string(thread) + "_" + std::to_string(i);
                const std::string expected = std::to_string(thread) + ":" + std::to_string(i);
                const auto status = db.Get(key, &value);
                CHECK(status.ok());
                if (status.ok()) CHECK(value == expected);
            }
        }
    }
    SafeRemoveAll(opt.db_path);
}

// 验证意图: 小 L1 容量（16KiB）下 600 键×64B 必然溢出到 L2——
// 手动 Compact 后断言 L2 非空且全部键可读，守护多层逐级下沉路径。
static void TestLeveledCompactionMultiLevel() {
    lsm::Options opt;
    opt.db_path = FreshPath("leveled");
    opt.memtable_entries = 50;
    opt.level0_trigger = 2;
    opt.max_bytes_for_level_base = 16 * 1024;
    opt.max_file_size = 4 * 1024;
    opt.block_cache_capacity = 16 * 1024 * 1024;

    {
        lsm::DB db(opt);
        for (int i = 0; i < 600; ++i)
            CHECK(db.Put("k" + std::to_string(i), std::string(64, 'v')).ok());
        CHECK(db.Flush().ok());
        CHECK(db.Compact().ok());

        auto st = db.GetStats();
        std::printf("  leveled: levels =");
        for (auto n : st.level_files) std::printf(" %zu", n);
        std::printf("\n");

        // L2 应至少有一个文件
        CHECK(st.level_files.size() >= 3);
        CHECK(st.level_files[2] > 0);

        std::string v;
        for (int i = 0; i < 600; ++i)
            CHECK(db.Get("k" + std::to_string(i), &v).ok());
    }
    SafeRemoveAll(opt.db_path);
}

// ============================================================================
// [10] Leveled Compaction 层内不重叠
// ============================================================================
// 验证意图: 更小的 L1（8KiB）制造更多归并轮次后，全部 400 键仍可读——
// 若归并破坏 Ln 层内不重叠（输出与未参与文件交叠），读会丢键/串值。
static void TestLeveledNoOverlap() {
    lsm::Options opt;
    opt.db_path = FreshPath("leveled_nov");
    opt.memtable_entries = 50;
    opt.level0_trigger = 2;
    opt.max_bytes_for_level_base = 8 * 1024;
    opt.max_file_size = 4 * 1024;
    opt.block_cache_capacity = 16 * 1024 * 1024;

    {
        lsm::DB db(opt);
        for (int i = 0; i < 400; ++i)
            CHECK(db.Put("k" + std::to_string(i), std::string(64, 'v')).ok());
        CHECK(db.Flush().ok());
        CHECK(db.Compact().ok());

        auto st = db.GetStats();
        std::printf("  no-overlap: levels =");
        for (auto n : st.level_files) std::printf(" %zu", n);
        std::printf("\n");

        std::string v;
        for (int i = 0; i < 400; ++i)
            CHECK(db.Get("k" + std::to_string(i), &v).ok());
    }
    SafeRemoveAll(opt.db_path);
}

// 功能: 把 DB 当前状态与 std::map 参照模型逐键比对（80 键全域）。
// 守护不变量: 模型中不存在 → NotFound；存在 → 值必须逐字节相等。
static void CheckModel(lsm::DB& db, const std::map<std::string, std::string>& model) {
    std::string value;
    // 循环: 覆盖整个键域（含从未写过的键），检验删除与覆盖语义。
    for (int i = 0; i < 80; ++i) {
        std::string key = "model_" + std::to_string(i);
        auto it = model.find(key);
        auto status = db.Get(key, &value);
        if (it == model.end()) CHECK(status.IsNotFound());
        else {
            CHECK(status.ok());
            if (status.ok() && value != it->second)
                std::fprintf(stderr, "model mismatch %s: expected=%s actual=%s\n",
                    key.c_str(), it->second.c_str(), value.c_str());
            if (status.ok()) CHECK(value == it->second);
        }
    }
}

// 验证意图: 模型对照（differential testing）——随机 Put/Delete 序列
// 同步作用于 DB 与 std::map，周期性 Flush 后全量比对，重启后再比对。
// 极小阈值（23 条轮转/128B 块/512B SST）让 500 次操作产生大量
// 轮转/多块 SST/归并，覆盖删除+覆盖+多版本交织的语义正确性。
static void TestModelBasedOperationsAndRestart() {
    lsm::Options opt;
    opt.db_path = FreshPath("model");
    opt.memtable_entries = 23;
    opt.block_size = 128;
    opt.max_file_size = 512;
    opt.level0_trigger = 8;
    opt.block_cache_capacity = 1024 * 1024;
    std::map<std::string, std::string> model;
    {
        lsm::DB db(opt);
        std::mt19937 rng(0x51A7);   // 固定种子：失败可复现
        // 循环: 500 次随机操作，键域 80。
        for (int i = 0; i < 500; ++i) {
            std::string key = "model_" + std::to_string(rng() % 80);
            // 分支: 约 1/5 概率删除，否则覆盖写；模型同步更新。
            if (rng() % 5 == 0) {
                CHECK(db.Delete(key).ok());
                model.erase(key);
            } else {
                std::string value = "value_" + std::to_string(i);
                CHECK(db.Put(key, value).ok());
                model[key] = std::move(value);
            }
            // 每 41 次操作（质数间隔，避免与轮转周期共振）Flush 并全量比对。
            if (i % 41 == 0) {
                CHECK(db.Flush().ok());
                CheckModel(db, model);
            }
        }
        CHECK(db.Flush().ok());
        CheckModel(db, model);
    }
    {
        // 重启后模型仍须一致：持久化不改变语义。
        lsm::DB db(opt);
        CheckModel(db, model);
    }
    SafeRemoveAll(opt.db_path);
}

// 验证意图: 同一 user_key 的多个版本被切进不同数据块（96B 超小块）时，
// 点查必须返回 seq 最大的最新版本（internal_key 排序: user_key 升序、
// seq 降序）。守护跨块版本选择与块内二分的边界正确性。
static void TestRepeatedKeyAcrossDataBlocks() {
    lsm::Options opt;
    opt.db_path = FreshPath("hot_key_blocks");
    opt.memtable_entries = 1000;
    opt.block_size = 96;
    opt.max_file_size = 1024 * 1024;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("hot", "old-value").ok());
        // 循环: 热点键 80 个版本 + 交错旁键，强制版本跨多个数据块。
        for (int i = 0; i < 80; ++i) {
            CHECK(db.Put("hot", "revision-" + std::to_string(i) + std::string(20, 'x')).ok());
            CHECK(db.Put("side-" + std::to_string(i), "side-value").ok());
        }
        CHECK(db.Flush().ok());
        std::string value;
        CHECK(db.Get("hot", &value).ok());
        CHECK(value == "revision-79" + std::string(20, 'x'));
    }
    SafeRemoveAll(opt.db_path);
}

// 验证意图: SST 点查的 inline scratch 与长 key overflow fallback 均正确；
// 多个长公共前缀 key 跨 restart 点时仍能准确 Seek。
static void TestLongUserKeysAcrossRestartPoints() {
    lsm::Options opt;
    opt.db_path = FreshPath("long_user_keys_restart");
    opt.memtable_entries = 1000;
    opt.block_size = 2048;
    opt.block_cache_capacity = 1024 * 1024;
    const std::string prefix(280, 'p');
    std::vector<std::pair<std::string, std::string>> pairs;
    pairs.reserve(42);
    {
        lsm::DB db(opt);
        for (int i = 0; i < 40; ++i) {
            char suffix[8];
            std::snprintf(suffix, sizeof(suffix), "%05d", i);
            std::string key = prefix + suffix;
            std::string value = "long-value-" + std::to_string(i);
            pairs.emplace_back(key, value);
            CHECK(db.Put(key, value).ok());
        }
        // 探测键长度分别为 256（inline 最后一字节）和 257（overflow 首字节）。
        pairs.emplace_back(std::string(248, 'z'), "inline-boundary");
        CHECK(db.Put(pairs.back().first, pairs.back().second).ok());
        pairs.emplace_back(std::string(249, 'z'), "overflow-boundary");
        CHECK(db.Put(pairs.back().first, pairs.back().second).ok());

        CHECK(db.Flush().ok());
        for (int i : { 0, 15, 16, 31, 32, 39, 40, 41 }) {
            std::string value;
            CHECK(db.Get(pairs[static_cast<size_t>(i)].first, &value).ok());
            CHECK(value == pairs[static_cast<size_t>(i)].second);
        }
    }
    {
        lsm::DB db(opt);
        for (int i : { 0, 15, 16, 31, 32, 39, 40, 41 }) {
            std::string value;
            CHECK(db.Get(pairs[static_cast<size_t>(i)].first, &value).ok());
            CHECK(value == pairs[static_cast<size_t>(i)].second);
        }
    }
    SafeRemoveAll(opt.db_path);

    // 超长同一 user key 的多个版本被小 block_size 拆到不同数据块；
    // 继续验证 caller-owned overflow scratch 在跨块补查时保持有效。
    lsm::Options multi_opt = opt;
    multi_opt.db_path = FreshPath("long_hot_key_blocks");
    multi_opt.block_size = 96;
    const std::string hot_key = std::string(280, 'h') + "hot";
    const std::string latest = "revision-39" + std::string(20, 'x');
    {
        lsm::DB db(multi_opt);
        for (int i = 0; i < 40; ++i) {
            CHECK(db.Put(hot_key,
                "revision-" + std::to_string(i) + std::string(20, 'x')).ok());
            CHECK(db.Put("side-" + std::to_string(i), "side-value").ok());
        }
        CHECK(db.Flush().ok());
        std::string value;
        CHECK(db.Get(hot_key, &value).ok());
        CHECK(value == latest);
    }
    {
        lsm::DB db(multi_opt);
        std::string value;
        CHECK(db.Get(hot_key, &value).ok());
        CHECK(value == latest);
    }
    SafeRemoveAll(multi_opt.db_path);
}

// 验证意图: 连续 3 轮"开库→写→flush→关库"后文件号分配不回退、
// 不冲突（MANIFEST 持久化 next_file_number），第 4 次打开全部数据可读。
// 守护文件号单调性——号段回退会导致新 SST 覆盖旧文件。
static void TestFileNumbersSurviveMultipleRestarts() {
    lsm::Options opt;
    opt.db_path = FreshPath("file_numbers");
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    // 循环: 每轮独立 DB 生命周期，制造多次重启边界。
    for (int round = 0; round < 3; ++round) {
        lsm::DB db(opt);
        CHECK(db.Put("persist_" + std::to_string(round), "v" + std::to_string(round)).ok());
        CHECK(db.Flush().ok());
    }
    {
        lsm::DB db(opt);
        std::string value;
        for (int i = 0; i < 3; ++i) {
            CHECK(db.Get("persist_" + std::to_string(i), &value).ok());
            if (db.Get("persist_" + std::to_string(i), &value).ok())
                CHECK(value == "v" + std::to_string(i));
        }
    }
    SafeRemoveAll(opt.db_path);
}

// 验证意图: SST Sync 失败导致 Flush 失败后——已确认写入不丢（仍在
// memtable/WAL）、后续写入继续可用、重启后两条键都在。
// 守护不变量: flush 失败不得吞数据（immutable 回退/重试路径正确）。
static void TestFlushFailurePreservesWrites() {
    std::string path = FreshPath("flush_failure");
    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("before_failure", "kept").ok());
        // 注入: 下一次 .sst 的 Sync 失败 → Flush 必须报错。
        plan->Arm(test::FaultPoint::kSync, ".sst");
        CHECK(!db.Flush().ok());
        std::string value;
        CHECK(db.Get("before_failure", &value).ok());
        CHECK(db.Put("after_failure", "also_kept").ok());
        CHECK(db.Get("after_failure", &value).ok());
        if (db.Get("after_failure", &value).ok()) CHECK(value == "also_kept");
    }
    {
        lsm::DB db(opt);
        std::string value;
        CHECK(db.Get("before_failure", &value).ok());
        CHECK(db.Get("after_failure", &value).ok());
    }
    SafeRemoveAll(path);
}

// 验证意图: MANIFEST 引用的 SST 被外部删除后，打开必须失败——
// 绝不能静默跳过缺失文件当作"部分数据可用"（静默丢数据比拒绝服务更糟）。
static void TestMissingManifestSstIsNotSilentlySalvaged() {
    std::string path = FreshPath("missing_sst");
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("must_survive", "value").ok());
        CHECK(db.Flush().ok());
    }
    std::filesystem::path victim;
    for (const auto& p : SafeListDir(path)) {
        if (p.extension() == ".sst") { victim = p; break; }
    }
    CHECK(!victim.empty());
    if (!victim.empty()) SafeRemoveFile(victim);
    bool open_failed = false;
    try { lsm::DB db(opt); }
    catch (const std::exception&) { open_failed = true; }
    CHECK(open_failed);
    SafeRemoveAll(path);
}

// 验证意图: SST 首字节被翻转（破坏块内容/校验和）后，损坏必须在
// Recover 的首末块校验或后续 Get 中报告为 Corruption/IOError，而非 NotFound。
// 早期恢复校验允许在 DB 构造期就发现损坏，因此不再要求错误只能由 Get 触发。
static void TestCorruptSstReadIsNotNotFound() {
    std::string path = FreshPath("corrupt_sst");
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("corrupt_me", "value").ok());
        CHECK(db.Flush().ok());
    }
    std::filesystem::path sst;
    for (const auto& p : SafeListDir(path)) {
        if (p.extension() == ".sst") { sst = p; break; }
    }
    CHECK(!sst.empty());
    // 破坏手法: 首字节 XOR 0x7f（多位翻转，必然破坏 CRC32C 校验）。
    if (!sst.empty()) {
        std::fstream file(sst, std::ios::binary | std::ios::in | std::ios::out);
        char byte = 0;
        file.read(&byte, 1);
        byte ^= 0x7f;
        file.seekp(0);
        file.write(&byte, 1);
    }
    bool corruption_reported = false;
    try {
        lsm::DB db(opt);
        std::string value;
        const auto status = db.Get("corrupt_me", &value);
        corruption_reported = !status.ok() && !status.IsNotFound();
    }
    catch (const std::exception& e) {
        const std::string message = e.what();
        corruption_reported =
            message.find("Corruption") != std::string::npos ||
            message.find("checksum mismatch") != std::string::npos;
    }
    CHECK(corruption_reported);
    SafeRemoveAll(path);
}

// 验证意图: MANIFEST Sync 失败必须让 Flush 报错（版本变更未持久化
// 就不能确认 flush 成功），错误可观察、不被吞掉。
static void TestInjectedManifestFailureIsObservable() {
    std::string path = FreshPath("manifest_failure");
    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("manifest_key", "value").ok());
        plan->Arm(test::FaultPoint::kSync, "MANIFEST-");
        CHECK(!db.Flush().ok());
    }
    SafeRemoveAll(path);
}

// 验证意图: 恢复阶段读 CURRENT 失败必须让打开失败——
// 读不到 CURRENT 就不知道用哪个 MANIFEST，绝不能当作新库继续。
static void TestInjectedRecoveryReadFailureIsNotIgnored() {
    std::string path = FreshPath("read_failure");
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("read_failure_key", "value").ok());
        CHECK(db.Flush().ok());
    }
    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    plan->Arm(test::FaultPoint::kRead, "CURRENT");
    bool open_failed = false;
    try { lsm::DB db(opt); }
    catch (const std::exception&) { open_failed = true; }
    CHECK(open_failed);
    SafeRemoveAll(path);
}

// 验证意图: WAL Append 失败必须传播到 Put 返回值——WAL 没写成功
// 就绝不能向用户确认写入（否则崩溃后丢已确认数据）。
static void TestInjectedWalAppendFailurePropagates() {
    std::string path = FreshPath("wal_write_failure");
    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    lsm::Options opt;
    opt.db_path = path;
    opt.block_cache_capacity = 1024 * 1024;
    // 关写缓冲：故障注入命中底层 Append，需小 Put 即时下发（库默认 64KiB
    // 缓冲会把小写聚合进用户态，不触发底层 Append，故障无法命中）。
    opt.write_buffer_bytes = 0;
    {
        lsm::DB db(opt);
        plan->Arm(test::FaultPoint::kAppend, ".log");
        CHECK(!db.Put("must_not_ack", "value").ok());
    }
    SafeRemoveAll(path);
}

// 验证意图: CURRENT.tmp → CURRENT 的原子重命名失败时，新库创建必须
// 中止——CURRENT 是 MANIFEST 指针的原子切换点，半成品状态不可接受。
static void TestCurrentRenameFailureStopsOpen() {
    std::string path = FreshPath("rename_failure");
    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    plan->Arm(test::FaultPoint::kRenameFile, "CURRENT.tmp");
    lsm::Options opt;
    opt.db_path = path;
    opt.block_cache_capacity = 1024 * 1024;
    bool open_failed = false;
    try { lsm::DB db(opt); }
    catch (const std::exception&) { open_failed = true; }
    CHECK(open_failed);
    SafeRemoveAll(path);
}

// 验证意图: SyncDir 失败（新文件目录项未持久化）必须让打开失败——
// 崩溃后目录项可能消失，文件"存在"只是假象，不能带病运行。
static void TestDirectorySyncFailureStopsOpen() {
    std::string path = FreshPath("dirsync_failure");
    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    plan->Arm(test::FaultPoint::kSyncDir, path);
    lsm::Options opt;
    opt.db_path = path;
    opt.block_cache_capacity = 1024 * 1024;
    bool open_failed = false;
    try { lsm::DB db(opt); }
    catch (const std::exception&) { open_failed = true; }
    CHECK(open_failed);
    SafeRemoveAll(path);
}

// 验证意图: 读 SST 时底层 I/O 失败，Get 必须返回错误而非 NotFound——
// 与损坏用例同一不变量: "读不到"≠"不存在"，防止 I/O 故障被误判为删键。
static void TestSstReadFailureIsNotReportedAsNotFound() {
    std::string path = FreshPath("sst_read_failure");
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("read_key", "value").ok());
        CHECK(db.Flush().ok());
    }
    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    {
        lsm::DB db(opt);
        plan->Arm(test::FaultPoint::kRead, ".sst");
        std::string value;
        auto status = db.Get("read_key", &value);
        CHECK(!status.ok());
        CHECK(!status.IsNotFound());
    }
    SafeRemoveAll(path);
}

// 验证意图: MANIFEST 首条记录长度字段被改成非法值（模拟截断/损坏）后，
// 打开必须失败——绝不能把解码失败当成"空版本"接受（等于静默丢全部数据）。
static void TestTruncatedManifestIsNotAcceptedAsEmptyVersion() {
    std::string path = FreshPath("truncated_manifest");
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("manifest_data", "value").ok());
        CHECK(db.Flush().ok());
    }
    std::filesystem::path manifest;
    for (const auto& p : SafeListDir(path)) {
        if (p.filename().string().find("MANIFEST-") == 0) {
            manifest = p;
            break;
        }
    }
    CHECK(!manifest.empty());
    if (!manifest.empty()) {
        std::fstream file(manifest, std::ios::binary | std::ios::in | std::ios::out);
        // 破坏手法: 首 4 字节（记录长度前缀）改成 0x7fffffff（约 2GiB，
        // 远超文件实际大小），解码器必须识别为非法而非读到 EOF 当空。
        const uint32_t invalid_length = 0x7fffffffu;
        file.write(reinterpret_cast<const char*>(&invalid_length), sizeof(invalid_length));
    }
    bool open_failed = false;
    try { lsm::DB db(opt); }
    catch (const std::exception&) { open_failed = true; }
    CHECK(open_failed);
    SafeRemoveAll(path);
}

// 验证意图: L0 有 tombstone、更深层（L3）仍有同键旧值时，
// PickCompaction 绝不能把该轮标记为 is_bottommost——
// 底层归并会丢弃 tombstone，导致深层旧值"复活"。
// 守护不变量: 只有确认更深层无该键数据时才允许丢删除标记。
static void TestCompactionDoesNotDropTombstoneAboveDeeperData() {
    lsm::Options opt;
    opt.level0_trigger = 1;
    lsm::Version version;
    version.levels.resize(4);
    auto tombstone = lsm::MakeInternalKey("target", 10, lsm::ValueType::kDeletion);
    auto old_value = lsm::MakeInternalKey("target", 1, lsm::ValueType::kValue);
    version.AddFile(0, {0, 10, tombstone, tombstone, 100}, nullptr);
    version.AddFile(3, {3, 30, old_value, old_value, 100}, nullptr);
    lsm::LeveledPolicy policy;
    auto inputs = policy.PickCompaction(version, opt);
    CHECK(inputs.size() == 1);
    if (!inputs.empty()) CHECK(!inputs[0].is_bottommost);
}

// 验证意图: LRU 命中必须刷新 recency——同分片容量只容 2 个 16B 条目，
// 插入第 3 个前 Lookup 第 1 个，若命中未刷新则第 1 个会被误逐出。
// 守护分片 LRU 的淘汰顺序正确性（热点块不被冷块挤掉）。
static void TestBlockCacheHitRefreshesRecency() {
    constexpr int shard_bits = 4;
    // 每分片容量 160B（约 2 个 16B 条目 + 句柄开销），逼出淘汰竞争。
    lsm::ShardedLRUCache cache(160 * (1 << shard_bits), shard_bits);
    // 复刻缓存内部的分片哈希（splitmix64 变体，常量与 block_cache.cpp
    // 一致），用于构造落在同一分片的 3 个键。
    auto shard_index = [](uint64_t file_number, uint64_t block_offset) {
        uint64_t h = file_number * 0x9E3779B97F4A7C15ULL + block_offset;
        h ^= h >> 30; h *= 0xBF58476D1CE4E5B9ULL;
        h ^= h >> 27; h *= 0x94D049BB133111EBULL;
        h ^= h >> 31;
        return static_cast<size_t>(h >> (64 - shard_bits));
    };
    std::vector<lsm::ShardedLRUCache::CacheKey> same_shard;
    // 循环: 递增 offset 直到凑齐 3 个同分片键（终止条件: size==3）。
    for (uint64_t offset = 1; same_shard.size() < 3; ++offset) {
        lsm::ShardedLRUCache::CacheKey key{1, offset};
        if (same_shard.empty() || shard_index(key.file_number, key.block_offset) ==
            shard_index(same_shard.front().file_number, same_shard.front().block_offset))
            same_shard.push_back(key);
    }
    // 序列: 插 A → 查 A → 插 B（满）→ 查 A（刷新 recency）→ 插 C
    //（应逐出 B 而非 A）→ 查 A 必须仍命中。
    cache.Insert(same_shard[0], std::string(16, 'a'));
    CHECK(cache.Lookup(same_shard[0]) != nullptr);
    cache.Insert(same_shard[1], std::string(16, 'b'));
    CHECK(cache.Lookup(same_shard[0]) != nullptr);
    cache.Insert(same_shard[2], std::string(16, 'c'));
    CHECK(cache.Lookup(same_shard[0]) != nullptr);
}

// 验证意图: 数据块 trailer 中的 CRC 被翻转后，SST 迭代器必须
// 立即失效并报 Corruption——顺序扫描路径与点查一样不能吞坏块。
static void TestSstIteratorRejectsBadBlockChecksum() {
    std::string path = FreshPath("iterator_crc");
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("iterator_crc_key", "value").ok());
        CHECK(db.Flush().ok());
    }
    std::filesystem::path sst;
    for (const auto& p : SafeListDir(path)) {
        if (p.extension() == ".sst") { sst = p; break; }
    }
    CHECK(!sst.empty());
    // 破坏手法（按磁盘格式定位，只读不改格式定义）:
    // footer 固定 kFooterSize(52B) 在文件尾 → 前 8B 是 index 块 offset；
    // index 每项布局: u32 klen | u64 block_offset | u64 block_size | ikey，
    // 故 index_off+4 跳过 klen 即首项的 block_offset/block_size；
    // 数据块尾 trailer=5B（1B 类型+4B CRC），offset+size+1 即 CRC 首字节，
    // 翻转最低位制造校验失败。
    if (!sst.empty()) {
        std::fstream file(sst, std::ios::binary | std::ios::in | std::ios::out);
        file.seekg(-static_cast<std::streamoff>(lsm::kFooterSize), std::ios::end);
        char footer[lsm::kFooterSize]{};
        file.read(footer, sizeof(footer));
        uint64_t index_offset = 0, block_offset = 0, block_size = 0;
        std::memcpy(&index_offset, footer, 8);
        file.seekg(static_cast<std::streamoff>(index_offset + 4), std::ios::beg);
        file.read(reinterpret_cast<char*>(&block_offset), 8);
        file.read(reinterpret_cast<char*>(&block_size), 8);
        file.seekg(static_cast<std::streamoff>(block_offset + block_size + 1), std::ios::beg);
        char crc_byte = 0;
        file.read(&crc_byte, 1);
        crc_byte ^= 0x1;
        file.seekp(static_cast<std::streamoff>(block_offset + block_size + 1), std::ios::beg);
        file.write(&crc_byte, 1);
    }
    auto cache = std::make_shared<lsm::ShardedLRUCache>(1024 * 1024, 2);
    auto reader = lsm::TableReader::Open(sst.string(), cache);
    CHECK(reader != nullptr);
    if (reader) {
        auto it = reader->NewIterator();
        CHECK(!it.Valid());
        CHECK(it.status().IsCorruption());
    }
    SafeRemoveAll(path);
}

// 验证意图: compaction 的两类 I/O 错误都必须传播且不破坏现场——
// (a) 输入 SST 损坏 → Run 返回 Corruption、无输出文件、输入文件保留；
// (b) 输出 Sync 失败 → Run 报错、半成品输出被清理、输入保留。
// 守护不变量: 归并失败绝不删除输入（否则丢数据），也不留下半成品输出。
static void TestCompactionPropagatesInputAndOutputErrors() {
    std::string db_path = FreshPath("compaction_error_source");
    std::string output_path = FreshPath("compaction_error_output");
    lsm::Options opt;
    opt.db_path = db_path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    SafeCreateDirs(output_path);

    std::filesystem::path sst_path;
    {
        lsm::DB db(opt);
        CHECK(db.Put("compaction_key", "value").ok());
        CHECK(db.Flush().ok());
    }
    for (const auto& p : SafeListDir(db_path)) {
        if (p.extension() == ".sst") {
            sst_path = p;
            break;
        }
    }
    CHECK(!sst_path.empty());

    // 场景 (a): 翻转输入 SST 首字节制造块损坏。
    if (!sst_path.empty()) {
        std::fstream file(sst_path, std::ios::binary | std::ios::in | std::ios::out);
        char byte = 0;
        file.read(&byte, 1);
        byte ^= 0x7f;
        file.seekp(0);
        file.write(&byte, 1);
    }

    {
        auto cache = std::make_shared<lsm::ShardedLRUCache>(1024 * 1024, 2);
        auto reader = lsm::TableReader::Open(sst_path.string(), cache);
        CHECK(reader != nullptr);
        if (reader) {
            lsm::CompactionPolicy::Input input;
            input.from_level = 0;
            input.to_level = 1;
            input.input_file_numbers.push_back(reader->FileNumber());
            input.is_bottommost = true;
            lsm::SyncCompactionIO compaction;
            std::vector<lsm::VersionEdit::FileMeta> outputs;
            uint64_t next_number = 9000;   // 独立号段，避免与 DB 内文件号冲突
            auto status = compaction.Run(input, { reader }, output_path,
                [&next_number](uint64_t* number) {
                    *number = next_number++;
                    return lsm::Status::OK();
                },
                opt, nullptr, &outputs);
            // 断言: 报 Corruption、零输出、输入仍在、无半成品 9000.sst。
            CHECK(!status.ok());
            CHECK(status.IsCorruption());
            CHECK(outputs.empty());
            {
                std::error_code ec;
                CHECK(std::filesystem::exists(sst_path, ec));
                CHECK(!std::filesystem::exists(
                    std::filesystem::path(output_path) / "9000.sst", ec));
            }
        }
    }

    SafeRemoveAll(output_path);
    SafeRemoveAll(db_path);

    // 场景 (b): 干净输入 + 输出目录 Sync 注入失败。
    db_path = FreshPath("compaction_output_failure_source");
    output_path = FreshPath("compaction_output_failure_dest");
    opt.db_path = db_path;
    SafeCreateDirs(output_path);
    {
        lsm::DB db(opt);
        CHECK(db.Put("compaction_key", "value").ok());
        CHECK(db.Flush().ok());
    }
    for (const auto& p : SafeListDir(db_path)) {
        if (p.extension() == ".sst") {
            sst_path = p;
            break;
        }
    }

    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    auto cache = std::make_shared<lsm::ShardedLRUCache>(1024 * 1024, 2);
    auto reader = lsm::TableReader::Open(sst_path.string(), cache);
    CHECK(reader != nullptr);
    if (reader) {
        // 注入: 输出目录下文件的 Sync 失败（路径子串匹配输出目录）。
        plan->Arm(test::FaultPoint::kSync, output_path);
        lsm::CompactionPolicy::Input input;
        input.from_level = 0;
        input.to_level = 1;
        input.input_file_numbers.push_back(reader->FileNumber());
        input.is_bottommost = true;
        lsm::SyncCompactionIO compaction;
        std::vector<lsm::VersionEdit::FileMeta> outputs;
        uint64_t next_number = 9001;
        auto status = compaction.Run(input, { reader }, output_path,
            [&next_number](uint64_t* number) {
                *number = next_number++;
                return lsm::Status::OK();
            },
            opt, nullptr, &outputs);
        CHECK(!status.ok());
        CHECK(outputs.empty());
        {
            std::error_code ec;
            CHECK(std::filesystem::exists(sst_path, ec));
            CHECK(!std::filesystem::exists(
                std::filesystem::path(output_path) / "9001.sst", ec));
        }
    }
    reader.reset();
    SafeRemoveAll(output_path);
    SafeRemoveAll(db_path);
}

// 验证意图: WAL 尾部有半截记录（模拟崩溃时写了一半）时，Recover 只
// 回放完整记录、丢弃残尾，且后续 Append 的 seq 从已恢复最大 seq 续接。
// 守护不变量: 残尾不产生幽灵记录；seq 单调不回退。
static void TestWalTruncatedTailKeepsOnlyCompleteRecords() {
    std::string path = FreshPath("wal_tail");
    {
        lsm::WAL wal(path, false, 40);   // 起始 seq=40（非 1，验证外部起点）
        uint64_t first_sequence = 0, second_sequence = 0;
        CHECK(wal.Append("a", "one", lsm::RecordType::kValue,
            &first_sequence).ok());
        CHECK(wal.Append("b", "two", lsm::RecordType::kValue,
            &second_sequence).ok());
        CHECK(first_sequence == 40);
        CHECK(second_sequence == 41);
    }
    {
        // 追加 3 字节残尾: 长度前缀声称 12 字节但实际没有后续内容——
        // 典型的"崩溃时写了一半"形态。
        std::ofstream file(path, std::ios::binary | std::ios::app);
        const char tail[] = { 12, 0, 0 };
        file.write(tail, sizeof(tail));
    }
    {
        // 恢复: 恰好 2 条完整记录（残尾被丢弃），seq 保持 40/41。
        lsm::WAL wal(path, false);
        std::vector<lsm::WAL::Record> records;
        CHECK(wal.Recover(0, &records).ok());
        CHECK(records.size() == 2);
        if (records.size() == 2) {
            CHECK(records[0].sequence == 40);
            CHECK(records[1].sequence == 41);
        }
        // 续写: 新记录 seq 必须是 42（截断残尾后从正确位置续接）。
        uint64_t next_sequence = 0;
        CHECK(wal.Append("c", "three", lsm::RecordType::kValue,
            &next_sequence).ok());
        CHECK(next_sequence == 42);
    }
    {
        // 再次恢复: 3 条记录，第 3 条 seq=42——续写内容完整落盘。
        lsm::WAL wal(path, false);
        std::vector<lsm::WAL::Record> records;
        CHECK(wal.Recover(0, &records).ok());
        CHECK(records.size() == 3);
        if (records.size() == 3) CHECK(records[2].sequence == 42);
    }
    SafeRemoveAll(path);
}

// 验证意图: WAL 记录 CRC 被翻转（非尾部截断，是完整记录内容损坏）时，
// Recover 必须报 Corruption 且零回放——坏记录绝不能被当作有效数据。
static void TestWalChecksumCorruptionIsReported() {
    std::string path = FreshPath("wal_corrupt_crc");
    {
        lsm::WAL wal(path, false);
        CHECK(wal.Append("crc_key", "crc_value", lsm::RecordType::kValue).ok());
    }
    {
        std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
        file.seekg(-1, std::ios::end);
        char byte = 0;
        file.read(&byte, 1);
        byte ^= 1;
        file.seekp(-1, std::ios::end);
        file.write(&byte, 1);
    }
    {
        lsm::WAL wal(path, false);
        std::vector<lsm::WAL::Record> records;
        auto status = wal.Recover(0, &records);
        CHECK(status.IsCorruption());
        CHECK(records.empty());
    }
    SafeRemoveAll(path);
}

// 验证意图: MANIFEST 末字节 CRC 损坏 → 打开必须失败。
// 版本日志损坏意味着文件布局不可信，带病打开可能读错/丢数据。
static void TestManifestChecksumCorruptionIsReported() {
    std::string path = FreshPath("manifest_crc");
    lsm::Options opt;
    opt.db_path = path;
    opt.memtable_entries = 1000;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("manifest_crc_key", "value").ok());
        CHECK(db.Flush().ok());
    }
    std::filesystem::path manifest;
    for (const auto& p : SafeListDir(path)) {
        if (p.filename().string().find("MANIFEST-") == 0) {
            manifest = p;
            break;
        }
    }
    CHECK(!manifest.empty());
    if (!manifest.empty()) {
        std::fstream file(manifest, std::ios::binary | std::ios::in | std::ios::out);
        file.seekg(-1, std::ios::end);
        char byte = 0;
        file.read(&byte, 1);
        byte ^= 1;
        file.seekp(-1, std::ios::end);
        file.write(&byte, 1);
    }
    bool open_failed = false;
    try { lsm::DB db(opt); }
    catch (const std::exception&) { open_failed = true; }
    CHECK(open_failed);
    SafeRemoveAll(path);
}

// 验证意图（WR-D6 适配）: 后台 flush 首次失败（注入 AppendAt 错误）后——
// (1) 库进入粘滞拒写态：新 Put 被拒绝且错误指明后台维护失败需重开恢复，
//     不再依赖后台自动重试（冻结期间调度闸门拒投）；
// (2) 前台 Flush 成功排空全部积压即清除冻结（瞬时故障恢复通道），
//     后续写入恢复；慢后台下新写入仍触发 stop 背压且峰值不越阈值；
// (3) 全部已确认键可读且重启后仍在。守护"失败冻结 → 显式恢复 →
//     背压解除"闭环与"已确认写不丢"不变量。
static void TestImmutableQueueBackpressureAndRetry() {
    const std::string path = FreshPath("immutable_backpressure");
    lsm::Options opt;
    opt.db_path = path;
    // 每条即轮转（entries=1）+ 慢后台（500ms）：保证队列堆到 stop 阈值。
    opt.memtable_entries = 1;
    opt.memtable_bytes = 1024 * 1024;
    opt.immutable_slowdown_threshold = 1;
    opt.immutable_stop_threshold = 2;
    opt.write_slowdown_delay_ms = 1;
    opt.bg_interval_ms = 500;
    opt.block_cache_capacity = 1024 * 1024;
    // 隔离变量：本用例靠「慢 flush + 故障滞留」堆队列触发背压。关写缓冲
    //（故障命中底层 AppendAt）+ 串行 flush（库默认 4 线程并行 flush 太快，
    // 队列堆不到 stop 阈值），恢复用例本意的受控慢后台。
    opt.write_buffer_bytes = 0;
    opt.flush_threads = 1;
    opt.parallel_flush_builders = 1;

    auto plan = std::make_shared<test::FaultPlan>();
    test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
    test::ScopedFileSystemOverride override_fs(&injected);
    lsm::Stats pressure_stats;
    {
        lsm::DB db(opt);
        // 注入: 首个 SST 的 AppendAt 失败 → 首次 flush 失败，immutable 滞留。
        plan->Arm(test::FaultPoint::kAppendAt, ".sst");
        CHECK(db.Put("first", "v1").ok());

        // 等待循环: 最多 3 秒，直到故障被后台 flush 消耗（IsArmed 变 false）。
        // 超时上限防挂死：后台若永不触发，用例要失败而不是卡住。
        const auto deadline = std::chrono::steady_clock::now() +
            std::chrono::seconds(3);
        while (plan->IsArmed() && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        CHECK(!plan->IsArmed());

        // WR-D6: 后台失败 → 粘滞拒写。等冻结生效（回调/置位有微小窗口），
        // 再断言新写被拒且错误指明后台维护失败；已确认键仍可读（读不冻结）。
        bool frozen = false;
        bool probe_written = false;   // 置位窗口内探测写可能已确认（须持久化）
        lsm::Status rejected = lsm::Status::OK();
        const auto freeze_deadline = std::chrono::steady_clock::now() +
            std::chrono::seconds(3);
        while (std::chrono::steady_clock::now() < freeze_deadline) {
            rejected = db.Put("while-frozen", "must-be-rejected");
            if (!rejected.ok()) { frozen = true; break; }
            probe_written = true;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        CHECK(frozen);
        CHECK(rejected.code() == lsm::Code::kIOError);
        CHECK(rejected.ToString().find("background maintenance failed") !=
            std::string::npos);
        std::string value;
        CHECK(db.Get("first", &value).ok() && value == "v1");

        // 瞬时故障已消耗：前台 Flush 排空全部积压 → 清除冻结（显式恢复通道）。
        CHECK(db.Flush().ok());
        CHECK(db.Put("second", "v2").ok());
        CHECK(db.Put("third", "v3").ok());

        // 恢复后受控慢后台下继续写：entries=1 每条轮转、bg 500ms 慢消化，
        // 队列堆到 stop 阈值触发停写背压（write_stops>0），峰值不越阈值。
        for (int i = 0; i < 6; ++i)
            CHECK(db.Put("more-" + std::to_string(i), "v").ok());
        pressure_stats = db.GetStats();
        CHECK(pressure_stats.write_stops > 0);
        // 关键: 峰值不超过 stop 阈值 → 停写确实拦住了队列增长。
        CHECK(pressure_stats.immutable_memtables_peak <= opt.immutable_stop_threshold);
        CHECK(db.Flush().ok());
        CHECK(db.Get("first", &value).ok() && value == "v1");
        CHECK(db.Get("second", &value).ok() && value == "v2");
        CHECK(db.Get("third", &value).ok() && value == "v3");
        for (int i = 0; i < 6; ++i)
            CHECK(db.Get("more-" + std::to_string(i), &value).ok() && value == "v");
        // 冻结置位与故障消耗之间存在微小窗口：探测写若在窗口内被确认，
        // 它也是已确认写，必须可读且重启后仍在；被拒则不得留下痕迹。
        if (probe_written)
            CHECK(db.Get("while-frozen", &value).ok() && value == "must-be-rejected");
        else
            CHECK(db.Get("while-frozen", &value).IsNotFound());
    }
    {
        lsm::DB db(opt);
        std::string value;
        CHECK(db.Get("first", &value).ok() && value == "v1");
        CHECK(db.Get("second", &value).ok() && value == "v2");
        CHECK(db.Get("third", &value).ok() && value == "v3");
        for (int i = 0; i < 6; ++i)
            CHECK(db.Get("more-" + std::to_string(i), &value).ok() && value == "v");
        const auto probe_read = db.Get("while-frozen", &value);
        CHECK(probe_read.IsNotFound() ||
            (probe_read.ok() && value == "must-be-rejected"));
    }
    SafeRemoveAll(path);
}

// 验证意图: sync_wal=true + 频繁轮转（2 条/代）产生多个 WAL 代际后——
// (1) 重启数据完整；(2) VersionSet 恢复出的 LogNumber 指向正确的活动 WAL；
// (3) 向该 WAL 以 LastSequence+1 续写，重开 DB 能回放出新键。
// 守护 WAL 代际与 MANIFEST 中 log_number/last_sequence 的一致性。
static void TestDurableWalGenerationRestart() {
    const std::string path = FreshPath("durable_wal_generations");
    lsm::Options opt;
    opt.db_path = path;
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;   // 严格每批落盘（库默认已改预算 10ms）
    opt.memtable_entries = 2;
    opt.memtable_bytes = 1024 * 1024;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        for (int i = 0; i < 8; ++i)
            CHECK(db.Put("durable-" + std::to_string(i),
                "value-" + std::to_string(i)).ok());
        CHECK(db.Flush().ok());
    }
    {
        lsm::DB db(opt);
        std::string value;
        for (int i = 0; i < 8; ++i) {
            CHECK(db.Get("durable-" + std::to_string(i), &value).ok());
            CHECK(value == "value-" + std::to_string(i));
        }
    }

    // 直接用 VersionSet 恢复元数据，取活动 WAL 号与最大 seq。
    uint64_t active_log = 0;
    uint64_t last_sequence = 0;
    {
        auto cache = std::make_shared<lsm::ShardedLRUCache>(1024 * 1024, 2);
        lsm::VersionSet versions(path, opt, cache);
        CHECK(versions.Recover().ok());
        active_log = versions.LogNumber();
        last_sequence = versions.LastSequence();
    }
    std::string active_wal_path;
    // 循环: 扫描 WAL-<代际>.log 文件，解析代际号找到活动 WAL。
    for (const auto& p : SafeListDir(path)) {
        const std::string name = p.filename().string();
        if (name.rfind("WAL-", 0) != 0 || p.extension() != ".log")
            continue;
        const size_t suffix = name.size() - 4;
        uint64_t generation = 0;
        try { generation = std::stoull(name.substr(4, suffix - 4)); }
        catch (const std::exception&) { continue; }
        if (generation == active_log) active_wal_path = p.string();
    }
    CHECK(active_log != 0 && !active_wal_path.empty());
    // 模拟"崩溃前最后一笔写入": 直接向活动 WAL 续写一条（seq 接续）。
    if (!active_wal_path.empty()) {
        lsm::WAL wal(active_wal_path, true, last_sequence + 1);
        CHECK(wal.OpenStatus().ok());
        uint64_t appended_sequence = 0;
        CHECK(wal.Append("wal-replay-key", "replayed-value",
            lsm::RecordType::kValue, &appended_sequence).ok());
        CHECK(appended_sequence == last_sequence + 1);
    }
    {
        // 重开 DB: WAL 回放必须把这条"崩溃前写入"恢复出来。
        lsm::DB db(opt);
        std::string value;
        CHECK(db.Get("wal-replay-key", &value).ok());
        CHECK(value == "replayed-value");
    }
    SafeRemoveAll(path);
}

// 验证意图: 4 线程对同一个键高频 Put/Delete（8 条即轮转，跨多个 WAL
// 代际）——seq 排序必须保证最终写入胜出；重启后 final-value 仍在；
// 删除全部 WAL 代际文件后打开必须失败（MANIFEST 引用的 WAL 缺失
// 不可静默接受）。守护同键多版本跨代际的全序正确性。
static void TestConcurrentSameKeyAcrossWalGenerations() {
    const std::string path = FreshPath("same_key_wal_generations");
    lsm::Options opt;
    opt.db_path = path;
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;   // 严格每批落盘（库默认已改预算 10ms）
    opt.memtable_entries = 8;
    opt.memtable_bytes = 1024 * 1024;
    opt.block_cache_capacity = 1024 * 1024;
    {
        lsm::DB db(opt);
        std::atomic<int> errors{ 0 };
        std::vector<std::thread> writers;
        // 循环: 4 写者各 80 次操作，约 1/3 删除、2/3 覆盖写同一键。
        for (int thread = 0; thread < 4; ++thread) {
            writers.emplace_back([&, thread] {
                for (int i = 0; i < 80; ++i) {
                    lsm::Status status = ((i + thread) % 3 == 0)
                        ? db.Delete("shared-key")
                        : db.Put("shared-key", std::to_string(thread) + ":" +
                            std::to_string(i));
                    if (!status.ok()) errors.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        for (auto& writer : writers) writer.join();
        CHECK(errors.load(std::memory_order_relaxed) == 0);
        // join 后单线程写最终值：seq 最大，必须压制所有并发版本。
        CHECK(db.Put("shared-key", "final-value").ok());
        CHECK(db.Flush().ok());
        std::string value;
        CHECK(db.Get("shared-key", &value).ok() && value == "final-value");
    }
    {
        // 重启后最终值不变。
        lsm::DB db(opt);
        std::string value;
        CHECK(db.Get("shared-key", &value).ok() && value == "final-value");
    }

    // 收集全部 WAL 代际文件并删除，验证缺失 WAL 时打开必须失败。
    std::vector<std::filesystem::path> wal_generations;
    for (const auto& p : SafeListDir(path)) {
        const std::string name = p.filename().string();
        if (name.rfind("WAL-", 0) == 0 && p.extension() == ".log")
            wal_generations.push_back(p);
    }
    CHECK(!wal_generations.empty());
    for (const auto& wal_path : wal_generations) {
        // 容错删除（瞬态占用短重试）；最终仍存在才判失败。
        SafeRemoveFile(wal_path);
        std::error_code ec;
        CHECK(!std::filesystem::exists(wal_path, ec));
    }
    bool missing_wal_rejected = false;
    try { lsm::DB db(opt); }
    catch (const std::exception&) { missing_wal_rejected = true; }
    CHECK(missing_wal_rejected);
    SafeRemoveAll(path);
}

// 功能: 用例执行器——打印 RUN/OK/FAILED 与耗时，捕获异常计为失败。
// 原理: 比较执行前后 failures 差值判定本用例结果；异常不中断整个套件，
//       后续用例继续跑，一次运行暴露全部问题。
template<class F>
static void RunTest(const char* name, F&& test) {
    ++tests_run;
    const int failures_before = failures;
    const auto started = std::chrono::steady_clock::now();
    std::printf("[ RUN      ] %s\n", name);
    std::fflush(stdout);
    try {
        test();
    } catch (const std::exception& e) {
        std::fprintf(stderr, "[ EXCEPTION ] %s: %s\n", name, e.what());
        ++failures;
    } catch (...) {
        std::fprintf(stderr, "[ EXCEPTION ] %s: unknown\n", name);
        ++failures;
    }
    const double elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - started).count();
    std::printf("[ %s ] %s (%.3fs)\n",
        failures == failures_before ? "       OK" : "  FAILED", name, elapsed);
}

// ============================================================================
// main
// ============================================================================
// 功能: 套件入口。顺序注册全部用例；返回 0=全过，1=存在失败断言/异常。
int main() {
    const auto suite_started = std::chrono::steady_clock::now();
    std::printf("=== LSM-Tree regression tests ===\n");
    std::printf("CRC32C backend: %s\n", lsm::CRC32C::EffectiveBackendName().c_str());
    const char* db_root = std::getenv("LSM_TEST_DB_ROOT");
    if (db_root && *db_root) std::printf("Test database root: %s\n", db_root);

    RunTest("Arena", TestArena);
    RunTest("MANIFEST round-trip", TestManifestRoundTrip);
    RunTest("Compaction clean cut", TestCleanCutExpansion);
    RunTest("VersionManager isolation", TestVersionManagerIsolation);
    RunTest("SuperVersion deferred release", TestSuperVersionDeferredRelease);
    RunTest("RCU purge allocation failure preserves pending views",
        TestRcuPurgeFailurePreservesPendingViews);
    RunTest("WAL group commit", TestWalGroupCommit);
    RunTest("Write-path diagnostics", TestWritePathDiagnostics);
    RunTest("WAL reset during writes", TestWalResetDuringWrites);
    RunTest("WAL reset during CAS writes", TestWalResetDuringCasWrites);
    RunTest("WAL CAS leader handoff progress", TestWalCasLeaderHandoffProgress);
    RunTest("WAL CAS oversized records and batches", TestWalCasLargeRecordsAndBatches);
    RunTest("CRUD and restart", TestCrudAndRestart);
    RunTest("Compaction preservation", TestCompactionPreservesUninvolved);
    RunTest("Concurrent stress", TestConcurrentStress);
    RunTest("Concurrent writer backpressure progress", TestConcurrentWriterBackpressureMakesProgress);
    RunTest("Leveled compaction", TestLeveledCompactionMultiLevel);
    RunTest("Leveled non-overlap", TestLeveledNoOverlap);
    RunTest("Model operations and restart", TestModelBasedOperationsAndRestart);
    RunTest("Repeated key across blocks", TestRepeatedKeyAcrossDataBlocks);
    RunTest("Long user keys across restart points", TestLongUserKeysAcrossRestartPoints);
    RunTest("File number recovery", TestFileNumbersSurviveMultipleRestarts);
    RunTest("Flush failure preservation", TestFlushFailurePreservesWrites);
    RunTest("Missing manifest SST", TestMissingManifestSstIsNotSilentlySalvaged);
    RunTest("Corrupt SST status", TestCorruptSstReadIsNotNotFound);
    RunTest("MANIFEST sync failure injection", TestInjectedManifestFailureIsObservable);
    RunTest("Recovery read failure", TestInjectedRecoveryReadFailureIsNotIgnored);
    RunTest("WAL append failure", TestInjectedWalAppendFailurePropagates);
    RunTest("CURRENT rename failure", TestCurrentRenameFailureStopsOpen);
    RunTest("Directory sync failure", TestDirectorySyncFailureStopsOpen);
    RunTest("SST read failure status", TestSstReadFailureIsNotReportedAsNotFound);
    RunTest("Truncated MANIFEST", TestTruncatedManifestIsNotAcceptedAsEmptyVersion);
    RunTest("Tombstone bottommost range", TestCompactionDoesNotDropTombstoneAboveDeeperData);
    RunTest("Block cache recency", TestBlockCacheHitRefreshesRecency);
    RunTest("SST iterator checksum", TestSstIteratorRejectsBadBlockChecksum);
    RunTest("Compaction error propagation", TestCompactionPropagatesInputAndOutputErrors);
    RunTest("WAL truncated tail and sequence", TestWalTruncatedTailKeepsOnlyCompleteRecords);
    RunTest("WAL checksum corruption", TestWalChecksumCorruptionIsReported);
    RunTest("MANIFEST checksum corruption", TestManifestChecksumCorruptionIsReported);
    RunTest("Immutable queue backpressure and retry", TestImmutableQueueBackpressureAndRetry);
    RunTest("Durable WAL generation restart", TestDurableWalGenerationRestart);
    RunTest("Concurrent same key across WAL generations", TestConcurrentSameKeyAcrossWalGenerations);

    const double suite_seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - suite_started).count();
    if (failures == 0) {
        std::printf("\n[PASS] all tests (%d cases; %.3fs)\n", tests_run, suite_seconds);
        std::fflush(stdout);      // ★ 强制 flush，防止 abort 时丢失
        return 0;
    }
    std::printf("\n[FAIL] %d checks failed across %d test cases in %.3fs\n",
        failures, tests_run, suite_seconds);
    std::fflush(stdout);
    return 1;
}
