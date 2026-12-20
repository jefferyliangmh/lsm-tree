// ============================================================================
// 文件: tests/test_data_integrity.cpp
// 模块: 数据正确性全节点核查（用户视角）
// 职责: 从用户视角核查「读写路径各节点的数据不会被破坏」——覆盖《评价L》
//       六个确认缺陷的精确暴露场景、跨配置差分、多轮重启、损坏注入矩阵。
//       已知缺陷以普通回归断言门禁；仍未覆盖的场景明确标注，不以未触发冒充通过。
//
// 判定标准（业界共识）: visibility（快照可见性）、last-write-wins、
//   delete-wins、删除后 NotFound、全量键值一致（含值完整性与顺序）。
//
// 专项映射:
//   #1 WAL Sync 失败（Append 成功）→ 活库 vs 重开三事实对照
//   #2 MergeOperator + 并发 Get/Flush/Compaction（SuperVersion 生命周期与值完整性）
//   #3 CompactionFilter 丢弃最新值 + 下层旧值 → 旧值复活
//   #4 DeleteRange 多轮 compaction → 删除持久不复活
//   #5 迭代器 seq 过滤正向验证（取号后未插入的精确空洞窗口留待二期）
//   #6 SST Footer / Meta / DataBlock / Index 结构损坏注入 → 拒绝损坏而非静默漏读
//   #7 子进程异常退出（绕过 DB 析构）→ WAL 重放与独立逻辑模型交叉验证
// ============================================================================
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <exception>
#include <iterator>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "lsm/db.h"
#include "lsm/crc32c.h"

#ifdef _WIN32
#include <process.h>
#else
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#endif
#include "lsm/meta_block.h"
#include "lsm/compaction_filter.h"
#include "lsm/merge_operator.h"
#include "lsm/options.h"
#include "lsm/sstable.h"
#include "test_support.h"

namespace fs = std::filesystem;

// ---------------- 输出与判定 ----------------
// 结果计数：PASS 数 / BUG 数（检测到数据完整性缺陷，必须阻塞）/ FAIL 数。
static int g_pass = 0, g_bug = 0, g_fail = 0;
static std::string g_executable_path;

// 常规断言：期望正确行为成立。不成立 = FAIL（测试程序自身逻辑错或回归）。
#define CHECK(cond, what) do { \
    const std::string _w = (what); \
    if (cond) { std::printf("[  OK  ] %s\n", _w.c_str()); ++g_pass; } \
    else { std::printf("[ FAIL ] %s\n", _w.c_str()); ++g_fail; } \
    std::fflush(stdout); \
} while (0)

// 缺陷断言：cond = 检测到静默损坏/错误行为。任何 [BUG] 都必须令进程失败；
// 保留独立 BUG 诊断类别，但不允许已知数据缺陷以绿色 CI 通过。
#define CHECK_BUG(cond, what, evidence) do { \
    const std::string _w = (what); const std::string _e = (evidence); \
    if (cond) { std::printf("[ BUG  ] %s —— %s\n", _w.c_str(), _e.c_str()); ++g_bug; } \
    else { std::printf("[  OK  ] %s（缺陷已修复）\n", _w.c_str()); ++g_pass; } \
    std::fflush(stdout); \
} while (0)

// 临时目录 RAII：构造时 remove_all + 创建，析构时 remove_all。
struct TmpDir {
    fs::path p;
    explicit TmpDir(const char* name) {
        p = fs::temp_directory_path() / name;
        std::error_code ec;
        fs::remove_all(p, ec);
        fs::create_directories(p, ec);
    }
    ~TmpDir() { std::error_code ec; fs::remove_all(p, ec); }
    std::string Str() const { return p.string(); }
};

// ---------------- 参考模型 ----------------
// 与 model_consistency 同款：std::map 存最终值（StringAppendOperator 拼接语义）。
// hist 记录每个 key 的操作序列（P/D/R/M），不一致时打印完整历史定位根因。
struct Model {
    std::map<std::string, std::string> kv;
    std::map<std::string, std::string> hist;
    void Put(const std::string& k, const std::string& v) { kv[k] = v; hist[k] += 'P'; }
    void Delete(const std::string& k) { kv.erase(k); hist[k] += 'D'; }
    void DeleteRange(const std::string& b, const std::string& e) {
        for (auto it = kv.lower_bound(b); it != kv.end() && it->first < e; ) {
            // Record the range tombstone in every key history it actually removes.
            // Storing 'R' only under the range start loses per-key provenance and
            // can misclassify a later Merge chain as merge-only.
            hist[it->first] += 'R';
            it = kv.erase(it);
        }
    }
    void Merge(const std::string& k, const std::string& v) { kv[k] += v; hist[k] += 'M'; }
};

// 全量校验：遍历 DB 全部 key 与模型对比（键集 + 完整值）。返回错误数。
// 注意: 纯 Merge 键（历史只有 Merge，无 Put/Delete）不进迭代器输出（operand
// 在 meta 区）——model 有而迭代器没有的 key 用 Get 点查验证（FullMerge）。
static int VerifyAll(lsm::DB& db, const Model& m, const char* tag) {
    int bad = 0;
    auto it = db.NewIterator();
    it->SeekToFirst();
    std::map<std::string, std::string> actual;
    std::string previous_key;
    bool have_previous = false;
    while (it->Valid()) {
        const std::string key(it->Key().data(), it->Key().size());
        const std::string value(it->Value().data(), it->Value().size());

        // map 会静默覆盖重复键，因此必须在插入前单独检查重复与严格递增顺序。
        if (have_previous && !(previous_key < key)) {
            std::printf("  [verify] %s: 迭代器顺序错误/重复键 prev_len=%zu key_len=%zu\n",
                tag, previous_key.size(), key.size());
            ++bad;
        }
        if (!actual.emplace(key, value).second) {
            std::printf("  [verify] %s: 迭代器重复返回同一 key（len=%zu）\n",
                tag, key.size());
            ++bad;
        }
        previous_key = key;
        have_previous = true;
        it->Next();
    }
    if (!it->status().ok()) {
        std::printf("  [verify] %s: 迭代错误: %s\n", tag, it->status().ToString().c_str());
        ++bad;
    }

    // 点查与迭代器是两条独立读路径：对模型中的每个 key 都执行 Get，
    // 不再只在迭代器缺键时才点查，避免其中一条路径静默错误被另一条掩盖。
    for (const auto& kv : m.kv) {
        std::string point_value;
        const lsm::Status point_status = db.Get(kv.first, &point_value);
        if (!point_status.ok() || point_value != kv.second) {
            std::printf("  [verify] %s: 点查不符 key_len=%zu st=%s got_len=%zu want_len=%zu hist=[%s]\n",
                tag, kv.first.size(), point_status.ToString().c_str(),
                point_value.size(), kv.second.size(),
                m.hist.count(kv.first) ? m.hist.at(kv.first).c_str() : "");
            ++bad;
        }

        const auto iter = actual.find(kv.first);
        if (iter != actual.end() && iter->second != kv.second) {
            std::printf("  [verify] %s: 迭代器值不符 key_len=%zu got_len=%zu want_len=%zu hist=[%s]\n",
                tag, kv.first.size(), iter->second.size(), kv.second.size(),
                m.hist.count(kv.first) ? m.hist.at(kv.first).c_str() : "");
            ++bad;
        }
        // DBIterator 会从 MemTable/SST 的 Merge metadata 收集 meta-only key，
        // 并通过 FullMerge 输出；因此纯 Merge key 也必须出现在迭代器中。
        // 不允许用“未物化”豁免掩盖迭代器漏键。
        if (iter == actual.end()) {
            const auto hist_it = m.hist.find(kv.first);
            std::printf("  [verify] %s: 迭代器漏掉模型 key（len=%zu hist=[%s])\n",
                tag, kv.first.size(),
                hist_it == m.hist.end() ? "" : hist_it->second.c_str());
            ++bad;
        }
    }

    for (const auto& kv : actual) {
        if (m.kv.find(kv.first) == m.kv.end()) {
            std::printf("  [verify] %s: 迭代器出现模型之外的 key（len=%zu）\n",
                tag, kv.first.size());
            ++bad;
        }
    }
    if (bad) std::printf("  [verify] %s: 不一致 %d 处（model=%zu iterator=%zu）\n",
        tag, bad, m.kv.size(), actual.size());
    return bad;
}

// ---------------- 专项 1: WAL Sync 失败的持久化不确定性 ----------------
// 注入：WAL Append 成功、Sync 失败。核查：
//   ① 调用方看到错误；② 当前进程没有把该批应用到 MemTable；
//   ③ 重启后结果允许 NotFound 或完整记录——Append 已成功但 fsync 失败时，
//      文件系统可能仍保留完整记录，也可能没有。失败不等价于事务回滚，
//      因此不得把「重启后一定不可见」当作 WAL 的通用持久性契约。
//      本测试仍要求恢复结果是完整的合法状态，不能出现损坏或部分值。
static void TestWalSyncFailureThreeFacts() {
    std::printf("=== #1 WAL Sync 失败：活库 vs 重开三事实 ===\n");
    TmpDir dir("lsm_integrity_wal_sync");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;   // 严格每批 fsync——注入点才会命中
    {
        auto plan = std::make_shared<test::FaultPlan>();
        test::FaultInjectingFileSystem injected(lsm::FileSystem::Default(), plan);
        test::ScopedFileSystemOverride override_fs(&injected);
        lsm::DB db(opt);
        CHECK(db.Put("stable-before-sync", "before").ok(),
            "#1 fixture write before the failing sync stays the recovery prefix");
        // The initial tracked segment must be created and synced before arming;
        // inject the user record's WAL Sync, not generation bootstrap.
        plan->Arm(test::FaultPoint::kSync, ".log", test::FaultAction::kError);
        lsm::Status s = db.Put("victim", "value");
        const bool caller_saw_error = !s.ok();
        CHECK(caller_saw_error, "#1 ① 调用方看到错误");
        std::string v;
        lsm::Status g = db.Get("victim", &v);
        CHECK(g.IsNotFound(), "#1 ② 活库 Get 看不到该写");
        CHECK(db.Get("stable-before-sync", &v).ok() && v == "before",
            "#1 ② 同步失败只冻结失败批次，水位之下的一致前缀仍可读");
    }   // db 析构（last_error_ 粘滞下 final flush 可能报错，忽略）
    {
        lsm::DB db2(opt);
        std::string v;
        lsm::Status g = db2.Get("victim", &v);
        // Append 成功而 Sync 失败后的落盘结果不确定；只允许完整旧值/完整新值。
        CHECK(g.IsNotFound() || (g.ok() && v == "value"),
            "#1 ③ 重开结果为 NotFound 或完整记录（fsync 失败语义）");
    }
}

// ---------------- WAL completion-watermark allocation failure ----------------
// A completed MemTable apply is not acknowledged until its contiguous sequence
// watermark is published. Inject failure after the pre-reserved slot is consumed;
// the active WAL must remain authoritative and reopen must replay the whole batch.
static void TestCompletionWatermarkFailureRecovery() {
    std::printf("=== Completion watermark allocation failure recovery ===\n");
    TmpDir dir("lsm_integrity_completion_failure");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;
    opt.memtable_entries = 100000;
    opt.memtable_bytes = 64ull * 1024 * 1024;
    opt.immutable_stop_threshold = 8;
    {
        lsm::DB db(opt);
        CHECK(db.Put("already-visible", "stable").ok(),
            "prefix write before the unpublished batch succeeds");
        lsm::WriteBatch batch;
        batch.Put("watermark-pending", "durable-value");
        lsm::DB::FailNextCompletionRangeAfterSlotReleaseForTesting();
        const lsm::Status write = db.Write(batch);
        CHECK(!write.ok(), "completion watermark failure is not acknowledged");
        std::string value;
        CHECK(db.Get("watermark-pending", &value).IsNotFound(),
            "value above the unpublished contiguous watermark stays invisible");
        CHECK(db.Get("already-visible", &value).ok() && value == "stable",
            "consistent prefix below an unpublished failed batch stays readable");
        CHECK(!db.Put("must-not-append", "value").ok(),
            "write generation freezes after completion publication failure");
        CHECK(!db.Flush().ok(),
            "Flush refuses to persist a batch whose completion watermark failed");
    }
    {
        lsm::DB reopened(opt);
        std::string value;
        CHECK(reopened.Get("watermark-pending", &value).ok() &&
              value == "durable-value",
            "reopen replays the complete WAL batch after watermark failure");
        CHECK(reopened.Get("must-not-append", &value).IsNotFound(),
            "rejected write is absent after watermark recovery");
    }
}

// ---------------- WR-D1 frozen read-your-writes barrier ----------------
// Construct a thread whose own acknowledged bound sits ABOVE a permanently
// frozen contiguous watermark: L's lower range pauses before publication, the
// main thread confirms a higher range (bound raised, watermark lags), then L's
// completion is failed -> generation frozen, hole never fills. Every implicit
// read after that — including threads that never wrote — must fail-closed.
// A successful Get of the prefix together with NotFound for the acknowledged
// higher key is silent loss: the write already returned OK and reopen will
// replay it. Snapshots taken before the hole keep their historical sequence.
// The barrier's bounded 10ms-poll wait guarantees termination once the freeze
// flag is set.
static void TestFrozenRywBarrierFailClosed() {
    std::printf("=== WR-D1 frozen read-your-writes barrier ===\n");
    TmpDir dir("lsm_integrity_frozen_ryw");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;
    opt.memtable_entries = 100000;
    opt.memtable_bytes = 64ull * 1024 * 1024;
    {
        lsm::DB db(opt);
        CHECK(db.Put("ryw-old", "old-value").ok(),
            "WR-D1 fixture write succeeds before freezing");
        auto historical = db.GetSnapshot();
        std::string primed;
        CHECK(db.Get("ryw-old", &primed, historical.get()).ok() &&
              primed == "old-value",
            "WR-D1 snapshot taken before the hole sees the committed prefix");

        // L: lower range, paused before its completion publication.
        lsm::DB::PauseNextCompletionRangeForTesting();
        lsm::Status low_status;
        std::thread low([&] { low_status = db.Put("ryw-low", "low-value"); });
        CHECK(lsm::DB::WaitPausedCompletionEnteredForTesting(10000),
            "WR-D1 freeze fixture: lower completion paused");
        // Main thread confirms a higher range: own bound raised, watermark lag.
        CHECK(db.Put("ryw-high", "high-value").ok(),
            "WR-D1 freeze fixture: higher range acknowledges above the hole");
        // Fail L's publication -> sticky freeze; the hole can never fill.
        lsm::DB::FailNextCompletionRangeAfterSlotReleaseForTesting();
        lsm::DB::ReleasePausedCompletionForTesting();
        low.join();
        CHECK(!low_status.ok(),
            "WR-D1 freeze fixture: lower completion failure is not acknowledged");

        // Same (bound-holding) thread: all five implicit entry points must
        // exit fail-closed instead of hanging or returning stale data.
        std::string v;
        auto st_get = db.Get("ryw-old", &v);
        CHECK(st_get.code() == lsm::Code::kIOError,
            "WR-D1 frozen implicit Get is fail-closed IOError (no stale read)");
        auto multi = db.MultiGet(std::vector<std::string>{ "ryw-old" });
        CHECK(multi.size() == 1 && multi[0].first.code() == lsm::Code::kIOError,
            "WR-D1 frozen MultiGet is fail-closed IOError");
        bool it_threw = false;
        try { auto it = db.NewIterator(); (void)it; }
        catch (...) { it_threw = true; }
        CHECK(it_threw, "WR-D1 frozen NewIterator throws fail-closed");
        bool pit_threw = false;
        try { auto it = db.NewPrefixIterator("ryw"); (void)it; }
        catch (...) { pit_threw = true; }
        CHECK(pit_threw, "WR-D1 frozen NewPrefixIterator throws fail-closed");
        bool snap_threw = false;
        try { auto s = db.GetSnapshot(); (void)s; }
        catch (...) { snap_threw = true; }
        CHECK(snap_threw, "WR-D1 frozen GetSnapshot throws fail-closed");

        // The acknowledged higher key must not come back as a quiet NotFound
        // on a thread that has no read-your-writes bound. The prefix below the
        // hole is also not a safe "current" view once a newer write was acked.
        std::string other_old;
        std::string other_high;
        lsm::Status other_old_status;
        lsm::Status other_high_status;
        lsm::Status other_snap_status;
        std::string other_snap_value;
        bool other_it_threw = false;
        bool other_snap_threw = false;
        std::vector<std::pair<lsm::Status, std::string>> other_multi;
        std::thread other([&] {
            other_old_status = db.Get("ryw-old", &other_old);
            other_high_status = db.Get("ryw-high", &other_high);
            other_multi = db.MultiGet(
                std::vector<std::string>{ "ryw-old", "ryw-high" });
            try { auto it = db.NewIterator(); (void)it; }
            catch (...) { other_it_threw = true; }
            try { auto s = db.GetSnapshot(); (void)s; }
            catch (...) { other_snap_threw = true; }
            other_snap_status = db.Get("ryw-old", &other_snap_value, historical.get());
        });
        other.join();
        CHECK(other_old_status.code() == lsm::Code::kIOError,
            "WR-D1 other threads fail-closed on the prefix below a frozen hole");
        CHECK(other_high_status.code() == lsm::Code::kIOError &&
              !other_high_status.IsNotFound(),
            "WR-D1 acknowledged higher key is IOError, not a quiet NotFound");
        CHECK(other_multi.size() == 2 &&
              other_multi[0].first.code() == lsm::Code::kIOError &&
              other_multi[1].first.code() == lsm::Code::kIOError,
            "WR-D1 other-thread MultiGet fail-closed for both the prefix and the acked key");
        CHECK(other_it_threw, "WR-D1 other-thread NewIterator throws fail-closed");
        CHECK(other_snap_threw, "WR-D1 other-thread GetSnapshot throws fail-closed");
        CHECK(other_snap_status.ok() && other_snap_value == "old-value",
            "WR-D1 explicit snapshot taken before the freeze stays readable on every thread");
        CHECK(db.Get("ryw-high", &v, historical.get()).IsNotFound(),
            "WR-D1 pre-freeze snapshot does not include the later acknowledged write");
        bool historical_it_ok = false;
        try {
            auto it = db.NewIterator(historical.get());
            it->Seek("ryw-old");
            historical_it_ok = it->Valid() && it->Key().ToString() == "ryw-old" &&
                it->Value().ToString() == "old-value";
        }
        catch (...) { historical_it_ok = false; }
        CHECK(historical_it_ok,
            "WR-D1 explicit snapshot iterator stays readable after the freeze");
    }
    {
        lsm::DB reopened(opt);
        std::string v;
        CHECK(reopened.Get("ryw-old", &v).ok() && v == "old-value",
            "WR-D1 reopen recovers acknowledged data after frozen barrier");
        // Both WAL batches were durable (Append+Sync succeeded); only the
        // completion publication failed. Reopen replays them completely,
        // matching TestCompletionWatermarkFailureRecovery semantics.
        CHECK(reopened.Get("ryw-high", &v).ok() && v == "high-value",
            "WR-D1 reopen replays the acknowledged higher batch");
        CHECK(reopened.Get("ryw-low", &v).ok() && v == "low-value",
            "WR-D1 reopen replays the durable lower batch whose publication failed");
    }
}

// ---------------- WR-D1 deterministic out-of-order read-your-writes ----------
// Pause writer L's completion publication at CompleteSequenceRange entry (WAL
// durable, MemTable applied, all WAL locks released). Writer H then confirms a
// higher sequence on its own thread while the contiguous watermark lags behind
// L's unpublished range. Every implicit read entry on H's thread must wait for
// L's release and then see H's write; without the barrier they would sample the
// lagging watermark and return NotFound. Deterministic (cv-gated), not timing.
// While H waits, the main thread churns the layout (Flush+Compact) so a reader
// that failed to pin its view before waiting would lose its own write.
static void TestRywDeterministicOutOfOrderVisibility() {
    std::printf("=== WR-D1 deterministic out-of-order visibility ===\n");
    TmpDir dir("lsm_integrity_ryw_out_of_order");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;
    opt.memtable_entries = 100000;
    opt.memtable_bytes = 64ull * 1024 * 1024;
    opt.level0_trigger = 1;   // 等待期间一次 Flush+Compact 即可换版丢弃旧视图历史
    lsm::DB db(opt);
    CHECK(db.Put("ryw-base", "base-value").ok(), "WR-D1 out-of-order fixture write");

    // Writer L: reserves the lower range, applies it, then pauses before
    // publishing its completion. It still holds write_mu_ shared, so the main
    // thread must not request exclusive-write operations until L is released.
    lsm::DB::PauseNextCompletionRangeForTesting();
    lsm::Status low_status;
    std::thread low([&] { low_status = db.Put("ryw-low", "low-value"); });
    CHECK(lsm::DB::WaitPausedCompletionEnteredForTesting(10000),
        "WR-D1 low-sequence completion deterministically paused before publication");

    // Writer H: confirms a higher sequence, then exercises every implicit entry.
    std::atomic<int> violations{ 0 };
    std::atomic<bool> high_write_ok{ false };
    std::atomic<bool> high_in_barrier{ false };
    std::thread high([&] {
        if (!db.Put("ryw-high", "high-value").ok()) return;
        high_write_ok.store(true, std::memory_order_release);
        std::string got;
        high_in_barrier.store(true, std::memory_order_release);
        auto st = db.Get("ryw-high", &got);   // blocks until L completes
        if (!st.ok() || got != "high-value")
            violations.fetch_add(1, std::memory_order_relaxed);
        auto multi = db.MultiGet(std::vector<std::string>{ "ryw-high" });
        if (multi.size() != 1 || !multi[0].first.ok() || multi[0].second != "high-value")
            violations.fetch_add(1, std::memory_order_relaxed);
        {
            auto it = db.NewIterator();
            it->Seek("ryw-high");
            if (!it->Valid() || it->Key().ToString() != "ryw-high" ||
                it->Value().ToString() != "high-value")
                violations.fetch_add(1, std::memory_order_relaxed);
        }
        {
            auto pit = db.NewPrefixIterator("ryw-h");
            pit->SeekToFirst();
            if (!pit->Valid() || pit->Key().ToString() != "ryw-high" ||
                pit->Value().ToString() != "high-value")
                violations.fetch_add(1, std::memory_order_relaxed);
        }
        {
            auto snap = db.GetSnapshot();
            std::string sv;
            auto sst = db.Get("ryw-high", &sv, snap.get());
            if (!sst.ok() || sv != "high-value")
                violations.fetch_add(1, std::memory_order_relaxed);
        }
    });

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!high_write_ok.load(std::memory_order_acquire) &&
        std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    CHECK(high_write_ok.load(std::memory_order_acquire),
        "WR-D1 higher-sequence write confirms while the lower range is unpublished");
    // Wait until H's Get has pinned its view and entered the barrier, then
    // release L FIRST so the paused writer drops write_mu_ shared before any
    // exclusive-write maintenance runs. H stays blocked on the watermark only
    // for the instant between release and L's publication; the churn below
    // still replaces the view H pinned, exercising pin-across-wait retention.
    const auto barrier_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!high_in_barrier.load(std::memory_order_acquire) &&
        std::chrono::steady_clock::now() < barrier_deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    lsm::DB::ReleasePausedCompletionForTesting();
    low.join();
    CHECK(low_status.ok(), "WR-D1 paused low-sequence write completes after release");
    CHECK(db.Flush().ok(), "WR-D1 layout churn Flush succeeds while a reader waits");
    CHECK(db.Compact().ok(), "WR-D1 layout churn Compact succeeds while a reader waits");
    high.join();
    CHECK(violations.load() == 0,
        "WR-D1 all implicit entry points see the confirmed higher-sequence own write");
    std::string v;
    CHECK(db.Get("ryw-low", &v).ok() && v == "low-value",
        "WR-D1 released low-sequence write is visible afterwards");
}

// ---------------- SuperVersion publication failure recovery ----------------
// Let rotation publish its staged future view, then fail the publication after
// the flush VersionEdit is durable. The previous view must stay readable, WAL
// cleanup must be skipped, and reopening must recover the committed SST.
static void TestSuperVersionPublicationFailureRecovery() {
    std::printf("=== SuperVersion publication failure recovery ===\n");
    TmpDir dir("lsm_integrity_superversion_failure");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;
    opt.memtable_entries = 100000;
    opt.memtable_bytes = 64ull * 1024 * 1024;
    opt.immutable_stop_threshold = 8;
    opt.level0_trigger = 16;
    opt.parallel_flush_builders = 1;
    opt.bg_interval_ms = 10000;
    {
        lsm::DB db(opt);
        CHECK(db.Put("published-after-reopen", "complete-value").ok(),
            "SuperVersion failure fixture WAL write succeeds");

        struct ResetInstallFailure {
            ~ResetInstallFailure() {
                lsm::VersionManager::DisableInstallFailureForTesting();
            }
        } reset;
        // RotateMemtable performs one staged Install. Fail the following install,
        // which is the read-view publication after the SST VersionEdit commits.
        lsm::VersionManager::FailInstallAfterForTesting(1);
        const lsm::Status flush = db.Flush();
        lsm::VersionManager::DisableInstallFailureForTesting();
        CHECK(!flush.ok(),
            "flush reports SuperVersion publication failure after durable commit");
        CHECK(!lsm::VersionManager::InstallFailurePendingForTesting(),
            "SuperVersion Install failure injection was consumed");

        std::string value;
        CHECK(db.Get("published-after-reopen", &value).ok() &&
              value == "complete-value",
            "the previous pinned SuperVersion remains readable after publication failure");
        CHECK(!db.Put("rejected-after-publication-failure", "value").ok(),
            "new writes are rejected until reopening after publication failure");
    }
    {
        lsm::DB reopened(opt);
        std::string value;
        CHECK(reopened.Get("published-after-reopen", &value).ok() &&
              value == "complete-value",
            "reopen reads the SST committed before SuperVersion publication failed");
        CHECK(reopened.Get("rejected-after-publication-failure", &value).IsNotFound(),
            "write rejected after publication failure is absent after reopen");

        std::atomic<bool> fallback_read_ok{ false };
        std::thread first_reader([&] {
            // This thread has no hazard slot for the new VersionManager yet.
            // Force slot registration to fail; GetReadView must use the
            // mutex-protected Ref fallback and still return the complete value.
            lsm::VersionManager::FailNextSlotRegistrationForTesting();
            std::string thread_value;
            const lsm::Status status = reopened.Get("published-after-reopen", &thread_value);
            fallback_read_ok.store(status.ok() && thread_value == "complete-value",
                std::memory_order_release);
        });
        first_reader.join();
        CHECK(fallback_read_ok.load(std::memory_order_acquire),
            "hazard-slot registration failure safely falls back to locked Ref");
        CHECK(!lsm::VersionManager::SlotRegistrationFailurePendingForTesting(),
            "hazard-slot failure injection was consumed");
    }
}

// ---------------- 并发 WriteBatch 的原子可见性 ----------------
// A batch reserves a contiguous WAL sequence range before applying its entries.
// A later writer may finish first; point reads must not use the maximum completed
// sequence (seq_) because that can cross A's unfinished range and expose a prefix
// of the batch. They must use the contiguous completed watermark.
static void TestConcurrentBatchAtomicVisibility() {
    std::printf("=== Concurrent WriteBatch atomic visibility ===\n");
    TmpDir dir("lsm_integrity_batch_atomic");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 1000000;
    opt.memtable_bytes = 1024ull * 1024 * 1024;
    opt.immutable_stop_threshold = 16;
    opt.collect_write_path_stats = true;  // exposes WAL record count before MemTable apply
    lsm::DB db(opt);

    lsm::WriteBatch batch;
    constexpr int kEntries = 50000;
    for (int i = 0; i < kEntries; ++i) {
        char key[32];
        std::snprintf(key, sizeof(key), "batch-%08d", i);
        batch.Put(key, "value");
    }

    std::atomic<bool> batch_done{ false };
    lsm::Status batch_status;
    std::thread batch_writer([&] {
        batch_status = db.Write(batch);
        batch_done.store(true, std::memory_order_release);
    });

    // WAL record accounting is updated by the leader before WriteInternal starts
    // applying the batch to MemTable. Waiting for it gives the following Put a
    // sequence range after this batch while its MemTable application is in flight.
    const auto wal_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool batch_wal_appended = false;
    while (std::chrono::steady_clock::now() < wal_deadline) {
        if (db.GetStats().write_path.wal_records >= static_cast<uint64_t>(kEntries)) {
            batch_wal_appended = true;
            break;
        }
        if (batch_done.load(std::memory_order_acquire)) break;
        std::this_thread::yield();
    }
    CHECK(batch_wal_appended, "batch WAL range observed before MemTable completion");
    if (!batch_wal_appended) {
        batch_writer.join();
        CHECK(batch_status.ok(), "large WriteBatch completed");
        return;
    }

    const lsm::Status later_status = db.Put("after-batch", "barrier");
    CHECK(later_status.ok(), "later write completes while large batch is applying");
    if (!later_status.ok()) {
        batch_writer.join();
        CHECK(batch_status.ok(), "large WriteBatch completes after barrier failure");
        return;
    }
    bool overlap_observed = !batch_done.load(std::memory_order_acquire);
    bool partial_visible = false;
    bool unexpected_status = false;
    const std::vector<std::string> sample_keys = {
        "batch-00000000",
        "batch-00012500",
        "batch-00025000",
        "batch-00037500",
        "batch-00049999"
    };
    while (overlap_observed && !batch_done.load(std::memory_order_acquire)) {
        // MultiGet captures one SuperVersion and one sequence boundary for the
        // entire key set. Separate Get calls are not an atomic observation:
        // the batch may legitimately complete between two calls, making an
        // all-visible result look like a partial prefix to the old test.
        const auto results = db.MultiGet(sample_keys);
        size_t visible = 0;
        size_t not_found = 0;
        for (size_t i = 0; i < results.size(); ++i) {
            const auto& result = results[i];
            if (result.first.ok()) {
                ++visible;
                if (result.second != "value") unexpected_status = true;
            }
            else if (result.first.IsNotFound()) {
                ++not_found;
            }
            else {
                unexpected_status = true;
            }
        }
        if (visible != 0 && not_found != 0) partial_visible = true;
        if (partial_visible || unexpected_status || visible == results.size()) break;
        std::this_thread::yield();
    }
    batch_writer.join();

    CHECK(overlap_observed, "later write overlapped unfinished batch application");
    CHECK(!partial_visible,
        "one MultiGet snapshot never exposes a partial WriteBatch");
    CHECK(!unexpected_status, "MultiGet remains error-free during batch overlap");
    CHECK(batch_status.ok(), "large WriteBatch completes successfully");
    if (batch_status.ok()) {
        bool all_visible = true;
        for (int i : { 0, kEntries / 4, kEntries / 2, 3 * kEntries / 4, kEntries - 1 }) {
            char key[32];
            std::snprintf(key, sizeof(key), "batch-%08d", i);
            std::string value;
            const lsm::Status st = db.Get(key, &value);
            if (!st.ok() || value != "value") all_visible = false;
        }
        CHECK(all_visible, "all sampled batch entries become visible after completion");
    }
}

// ---------------- 专项 2: Merge + 高频 Get 压力（#2） ----------------
// 启用 MergeOperator + 高频 Get + 强制轮转/flush/compact，制造「最后一个读者
// Unref 后回收」窗口。ASan 构建下可捕获 use-after-free。
static void TestMergeGetPressure() {
    std::printf("=== #2 Merge + 并发 Get/Flush/Compaction 生命周期压力 ===\n");
    TmpDir dir("lsm_integrity_merge");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 200;
    opt.level0_trigger = 2;
    opt.immutable_stop_threshold = 8;
    lsm::DB db(opt);
    db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());

    // Stable Merge value lives in SST meta while a writer repeatedly publishes
    // replacement SuperVersions through Flush/Compaction.
    CHECK(db.Put("steady", "base").ok(), "#2 建立稳定 base");
    CHECK(db.Merge("steady", "-operand").ok(), "#2 建立稳定 Merge operand");
    Model m;
    m.Put("steady", "base");
    m.Merge("steady", "-operand");
    CHECK(db.Flush().ok(), "#2 稳定 Merge key 刷入 SST");

    std::atomic<bool> stop_reader{ false };
    std::atomic<int> concurrent_bad{ 0 };
    std::atomic<int> iterator_bad{ 0 };
    // Seqlock the one key that is repeatedly merged while flush/compaction run.
    // When the epoch is unchanged around Get, its expected operand count is exact;
    // a transient view containing both an immutable and its committed SST applies
    // one or more operands twice and is detected deterministically.
    std::atomic<uint64_t> steady_epoch{ 0 };
    std::atomic<uint64_t> steady_merges{ 0 };
    std::thread reader([&] {
        while (!stop_reader.load(std::memory_order_acquire)) {
            const uint64_t before = steady_epoch.load(std::memory_order_seq_cst);
            if (before & 1u) continue;
            std::string got;
            const lsm::Status s = db.Get("steady", &got);
            // Sample the expected operand count before the closing epoch read.
            // A writer starting after that closing read must not make this
            // already-stable observation compare against a future merge count.
            const uint64_t expected = steady_merges.load(std::memory_order_acquire);
            const uint64_t after = steady_epoch.load(std::memory_order_seq_cst);
            if (before != after || (after & 1u)) continue;
            size_t actual = 0;
            size_t pos = 0;
            while ((pos = got.find("-race", pos)) != std::string::npos) {
                ++actual;
                pos += 5;
            }
            if (!s.ok() || got.rfind("base-operand", 0) != 0 || actual != expected)
                concurrent_bad.fetch_add(1, std::memory_order_relaxed);
        }
    });

    // Stress iterator source lifetime under the same publication/reclamation
    // load. Each iterator pins a SuperVersion and holds MemTable/TableReader
    // child iterators whose raw host pointers must outlive their destruction.
    std::thread iterator_reader([&] {
        while (!stop_reader.load(std::memory_order_acquire)) {
            try {
                auto it = db.NewIterator();
                if (!it) {
                    iterator_bad.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                it->SeekToFirst();
                size_t visited = 0;
                while (it->Valid() && visited < 8) {
                    // Touch both slices while the iterator owns its view.
                    const auto key = it->Key();
                    const auto value = it->Value();
                    if (key.empty() || value.empty())
                        iterator_bad.fetch_add(1, std::memory_order_relaxed);
                    ++visited;
                    it->Next();
                }
                if (visited == 0 || !it->status().ok())
                    iterator_bad.fetch_add(1, std::memory_order_relaxed);
                // Frequent scope exit exercises child-before-SuperVersion teardown.
                std::this_thread::yield();
            }
            catch (...) {
                iterator_bad.fetch_add(1, std::memory_order_relaxed);
            }
        }
    });

    std::mt19937 rng(7);
    int runtime_bad = 0;
    for (int i = 0; i < 4000; ++i) {
        if (i % 50 == 0) {
            steady_epoch.fetch_add(1, std::memory_order_seq_cst);  // odd: writer active
            const lsm::Status merge_status = db.Merge("steady", "-race");
            if (merge_status.ok()) {
                m.Merge("steady", "-race");
                steady_merges.fetch_add(1, std::memory_order_release);
            }
            steady_epoch.fetch_add(1, std::memory_order_seq_cst);  // even: stable
            if (!merge_status.ok()) ++runtime_bad;
        }
        const std::string k = "k" + std::to_string(rng() % 60);
        const std::string v(1 + rng() % 8, static_cast<char>('a' + rng() % 26));
        const int op = static_cast<int>(rng() % 100);
        std::string got;
        if (op < 40) {
            const lsm::Status st = db.Put(k, v);
            if (!st.ok()) ++runtime_bad;
            else m.Put(k, v);
        }
        else if (op < 55) {
            const lsm::Status st = db.Delete(k);
            if (!st.ok()) ++runtime_bad;
            else m.Delete(k);
        }
        else if (op < 90) {
            const lsm::Status st = db.Merge(k, v);
            if (!st.ok()) ++runtime_bad;
            else m.Merge(k, v);
        }
        else {
            const lsm::Status s = db.Get(k, &got);
            auto mit = m.kv.find(k);
            if (mit == m.kv.end()) { if (!s.IsNotFound()) ++runtime_bad; }
            else if (!s.ok() || got != mit->second) ++runtime_bad;
        }
        if (i % 100 == 99 && !db.Flush().ok()) ++runtime_bad;
        if (i % 300 == 299 && !db.Compact().ok()) ++runtime_bad;
    }

    stop_reader.store(true, std::memory_order_release);
    reader.join();
    iterator_reader.join();

    const int bad = VerifyAll(db, m, "#2 终态");
    CHECK(concurrent_bad.load(std::memory_order_relaxed) == 0,
        "#2 SuperVersion 替换期间 Merge 点查始终返回完整值");
    CHECK(iterator_bad.load(std::memory_order_relaxed) == 0,
        "#2 Flush/Compaction/RCU Purge 并发时迭代器无错误并安全销毁");
    CHECK(bad == 0 && runtime_bad == 0,
        "#2 Merge+Get/Flush/Compaction 压力下全量一致");
}

// ---------------- 专项 2a: Put/Delete 与隐式读者的 Merge operand 生命周期 ----------------
static void TestMergeOperandRetentionDuringImplicitReads() {
    std::printf("=== Put/Delete 与隐式读者的 Merge operand 生命周期 ===\n");
    TmpDir dir("lsm_integrity_merge_operand_lifetime");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100000;
    opt.level0_trigger = 8;
    lsm::DB db(opt);
    db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());

    constexpr int kOperands = 4096;
    CHECK(db.Put("race", "base").ok(), "Merge operand 生命周期测试建立 base");
    lsm::WriteBatch merge_batch;
    for (int i = 0; i < kOperands; ++i)
        merge_batch.entries.push_back({ lsm::RecordType::kMerge, "race", "x" });
    CHECK(db.Write(merge_batch).ok(), "建立完整旧 Merge operand 链");
    const std::string old_value = "base" + std::string(kOperands, 'x');

    std::atomic<bool> start{ false };
    std::atomic<bool> stop{ false };
    std::atomic<int> ready{ 0 };
    std::atomic<int> initial_reads{ 0 };
    std::atomic<int> bad{ 0 };
    std::atomic<uint64_t> read_count{ 0 };
    std::atomic<bool> diagnostic_claimed{ false };
    std::string first_bad_diagnostic;
    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&] {
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
            bool first_read = true;
            while (!stop.load(std::memory_order_acquire)) {
                std::string value;
                const lsm::Status status = db.Get("race", &value);
                read_count.fetch_add(1, std::memory_order_relaxed);
                if (first_read) {
                    initial_reads.fetch_add(1, std::memory_order_release);
                    first_read = false;
                }
                if (!status.ok() || (value != old_value && value != "replacement")) {
                    bad.fetch_add(1, std::memory_order_relaxed);
                    bool expected = false;
                    if (diagnostic_claimed.compare_exchange_strong(
                            expected, true, std::memory_order_acq_rel)) {
                        if (!status.ok()) {
                            first_bad_diagnostic = "status=" + status.ToString();
                        } else {
                            first_bad_diagnostic = "unexpected value size=" +
                                std::to_string(value.size()) + " prefix='" +
                                value.substr(0, 24) + "' suffix='" +
                                value.substr(value.size() > 24 ? value.size() - 24 : 0) + "'";
                        }
                    }
                }
            }
        });
    }

    while (ready.load(std::memory_order_acquire) != 4) std::this_thread::yield();
    start.store(true, std::memory_order_release);
    // Ensure every reader has completed one old-state read before the writer
    // begins, then keep all readers active across the Put publication window.
    while (initial_reads.load(std::memory_order_acquire) != 4)
        std::this_thread::yield();
    const lsm::Status put_status = db.Put("race", "replacement");
    stop.store(true, std::memory_order_release);
    for (auto& reader : readers) reader.join();
    CHECK(put_status.ok(), "覆盖旧 Merge 链的 Put 成功");
    if (bad.load(std::memory_order_relaxed) != 0) {
        std::printf("  [merge-race] reads=%llu bad=%d first=%s\n",
            static_cast<unsigned long long>(read_count.load(std::memory_order_relaxed)),
            bad.load(std::memory_order_relaxed), first_bad_diagnostic.c_str());
    }
    CHECK(bad.load(std::memory_order_relaxed) == 0,
        "并发隐式 Get 只观察完整旧 Merge 值或完整新 Put 值");

    CHECK(db.Delete("race").ok(), "删除 Merge key");
    CHECK(db.Merge("race", "after-delete").ok(), "删除后重新建立 Merge 链");
    std::string value;
    lsm::Status status = db.Get("race", &value);
    CHECK(status.ok() && value == "after-delete",
        "Delete 后新 Merge 不受旧 operand 污染");

    CHECK(db.Flush().ok(), "Merge operand 生命周期测试 Flush");
    CHECK(db.Compact().ok(), "Merge operand 生命周期测试 Compact");
    status = db.Get("race", &value);
    CHECK(status.ok() && value == "after-delete",
        "Flush/Compaction 后 Merge operand 结果保持正确");
}

// ---------------- 专项 2b: meta-only SST + 跨文件 Merge 顺序 ----------------
static void TestMergeOnlySstAndGlobalOperandOrder() {
    std::printf("=== Merge-only SST + 跨文件 operand 全局顺序 ===\n");
    TmpDir dir("lsm_integrity_merge_only");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100000;
    opt.level0_trigger = 2;
    const std::string expected = "base012345";
    {
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        CHECK(db.Merge("only_merge", "orphan").ok(), "纯 Merge key 写入");
        CHECK(db.Flush().ok(), "纯 Merge key 刷盘");
        std::string value;
        lsm::Status s = db.Get("only_merge", &value);
        CHECK(s.ok() && value == "orphan", "meta-only SST 的 operand 可读");
        CHECK(db.Put("ordered", "base").ok(), "跨 SST Merge 测试建立 base");
        CHECK(db.Flush().ok(), "跨 SST Merge 测试固化 base");
        for (int i = 0; i < 6; ++i) {
            CHECK(db.Merge("ordered", std::to_string(i)).ok(), "写入分代 Merge operand");
            CHECK(db.Flush().ok(), "分代 Merge operand 单独刷盘");
        }
        s = db.Get("ordered", &value);
        CHECK(s.ok() && value == expected, "跨 SST Merge operand 按全局 seq 顺序合并");
        CHECK(db.Compact().ok(), "meta-only / 多 SST operand Compaction");
        s = db.Get("ordered", &value);
        CHECK(s.ok() && value == expected, "Compaction 后 Merge operand 未丢失/重排");
        s = db.Get("only_merge", &value);
        CHECK(s.ok() && value == "orphan", "Compaction 后纯 Merge key 未丢失");
    }
    {
        lsm::DB db2(opt);
        db2.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        std::string value;
        lsm::Status s = db2.Get("ordered", &value);
        CHECK(s.ok() && value == expected, "重开后跨 SST Merge 顺序完整");
        s = db2.Get("only_merge", &value);
        CHECK(s.ok() && value == "orphan", "重开后 meta-only Merge key 完整");
    }
}

// ---------------- 专项：meta-only 表自动轮转（修复「Merge/DeleteRange 不推动自动轮转」）----------------
// 验证：max_wal_bytes=0 时，纯 Merge / 纯 DeleteRange 表仍能靠 memtable_entries 阈值
// 自动轮转固化（此前 Size()/Bytes() 只计点记录，纯 meta 表永不触发，只能靠 WAL 字节兜底）。
static void TestMetaOnlyAutoRotation() {
    std::printf("=== meta-only 表自动轮转（max_wal_bytes=0）===\n");
    // ① 纯 Merge 表
    {
        TmpDir dir("lsm_meta_merge_autorotate");
        lsm::Options opt;
        opt.db_path = dir.Str();
        opt.memtable_entries = 2;
        opt.memtable_bytes = 1ull << 40;   // 只测条数阈值，字节阈值放宽
        opt.max_wal_bytes = 0;             // 禁用 WAL 字节兜底
        opt.sync_wal = false;
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        CHECK(db.Merge("k", "a").ok(), "纯 Merge 表：写入 operand 1");
        CHECK(db.Merge("k", "b").ok(), "纯 Merge 表：写入 operand 2");
        bool flushed = false;
        for (int i = 0; i < 500 && !flushed; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            flushed = db.GetStats().flushes > 0;
        }
        CHECK(flushed, "纯 Merge 表靠 memtable_entries 自动轮转（flushes>0）");
        std::string v;
        lsm::Status s = db.Get("k", &v);
        CHECK(s.ok() && v == "ab", "纯 Merge 表自动轮转后结果正确");
    }
    // ② 纯 DeleteRange 表
    {
        TmpDir dir("lsm_meta_delrange_autorotate");
        lsm::Options opt;
        opt.db_path = dir.Str();
        opt.memtable_entries = 2;
        opt.memtable_bytes = 1ull << 40;
        opt.max_wal_bytes = 0;
        opt.sync_wal = false;
        lsm::DB db(opt);
        // 先固化一个点键，再用纯 DeleteRange 覆盖它。
        CHECK(db.Put("k", "v").ok(), "纯 DeleteRange 表：base 写入");
        CHECK(db.Flush().ok(), "纯 DeleteRange 表：base 固化（此时 meta 空）");
        const uint64_t flushes_before = db.GetStats().flushes;
        CHECK(db.DeleteRange("a", "z").ok(), "纯 DeleteRange 表：tombstone 1");
        CHECK(db.DeleteRange("m", "n").ok(), "纯 DeleteRange 表：tombstone 2");
        bool flushed = false;
        for (int i = 0; i < 500 && !flushed; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            flushed = db.GetStats().flushes > flushes_before;
        }
        CHECK(flushed, "纯 DeleteRange 表靠 memtable_entries 自动轮转（flushes 增加）");
        std::string v;
        lsm::Status s = db.Get("k", &v);
        CHECK(s.IsNotFound(), "纯 DeleteRange 表自动轮转后 tombstone 生效（k 被遮蔽）");
    }
}

// ---------------- 专项 2c-1: 空 user key 作为 Subcompaction pivot ----------------
static void TestSubcompactionEmptyKeyBoundary() {
    std::printf("=== Subcompaction empty-key pivot boundary ===\n");
    TmpDir dir("lsm_integrity_subcompaction_empty_pivot");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100000;
    opt.level0_trigger = 6;
    opt.bg_interval_ms = 5000;
    opt.subcompaction_threads = 2;
    opt.max_file_size = 1u << 20;

    {
        lsm::DB db(opt);
        // Every L0 input starts with the same legal empty user key. The sampled
        // pivot is therefore "", which must be treated as a real boundary,
        // not as the sentinel for an unbounded segment.
        for (int file = 0; file < 6; ++file) {
            CHECK(db.Put("", "empty-" + std::to_string(file)).ok(),
                "empty pivot: write empty user key to every L0 input");
            const std::string anchor = "anchor-" + std::to_string(file);
            CHECK(db.Put(anchor, "value-" + std::to_string(file)).ok(),
                "empty pivot: write per-file anchor");
            CHECK(db.Flush().ok(), "empty pivot: create L0 input");
        }

        CHECK(db.Compact().ok(), "empty pivot: run subcompaction");
        std::string level_files;
        CHECK(db.GetProperty("lsm.level-files", &level_files).ok(),
            "empty pivot: inspect committed Version file counts");
        CHECK(level_files.find("L0=0\n") != std::string::npos &&
              level_files.find("L1=1\n") != std::string::npos,
            "empty pivot: adjacent segments must not duplicate the full keyspace");

        std::string value;
        lsm::Status s = db.Get("", &value);
        CHECK(s.ok() && value == "empty-5",
            "empty pivot: latest empty-key value survives compaction");
        for (int file = 0; file < 6; ++file) {
            const std::string anchor = "anchor-" + std::to_string(file);
            s = db.Get(anchor, &value);
            CHECK(s.ok() && value == "value-" + std::to_string(file),
                "empty pivot: each partition key survives compaction");
        }
    }
    {
        lsm::DB reopened(opt);
        std::string value;
        lsm::Status s = reopened.Get("", &value);
        CHECK(s.ok() && value == "empty-5",
            "empty pivot: latest empty-key value survives reopen");
        for (int file = 0; file < 6; ++file) {
            const std::string anchor = "anchor-" + std::to_string(file);
            s = reopened.Get(anchor, &value);
            CHECK(s.ok() && value == "value-" + std::to_string(file),
                "empty pivot: anchor survives reopen");
        }
    }
}

// ---------------- 专项 2c: Subcompaction 输出分片的 Merge metadata 唯一性 ----------------
static void TestSubcompactionMergeMetadataUnique() {
    std::printf("=== Subcompaction 分片输出的 Merge metadata 唯一性 ===\n");
    TmpDir dir("lsm_integrity_subcompaction_meta");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100000;
    opt.level0_trigger = 6;             // six L0 inputs: choose normal L0 compaction
    opt.bg_interval_ms = 5000;          // explicit Compact owns the scheduling point
    opt.subcompaction_threads = 2;      // split the overlapping key space
    opt.max_file_size = 128;            // force each partition to emit multiple SSTs

    const auto key = [](int n) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "sub%05d", n);
        return std::string(buf);
    };
    {
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());

        // Six overlapping L0 files. Each carries Merge metadata, and the first
        // also provides a base value. Their distinct first keys create a stable
        // subcompaction pivot; max_file_size forces output splitting.
        for (int file = 0; file < 6; ++file) {
            // Every input SST needs at least one ordinary data key so the
            // subcompaction boundary sampler sees all six inputs.
            CHECK(db.Put(key(100 + file), "anchor").ok(),
                "subcompaction per-file data anchor");
            for (int n = file * 5; n < file * 5 + 30; ++n) {
                if (file == 0) CHECK(db.Put(key(n), "base").ok(), "subcompaction base Put");
                const std::string operand(1, static_cast<char>('A' + file));
                CHECK(db.Merge(key(n), operand).ok(), "subcompaction operand Merge");
            }
            CHECK(db.Flush().ok(), "subcompaction L0 input Flush");
        }

        CHECK(db.Compact().ok(), "subcompaction overlapping L0 compaction");
        size_t sst_count = 0;
        for (const auto& entry : fs::directory_iterator(dir.p))
            if (entry.path().extension() == ".sst") ++sst_count;
        CHECK(sst_count >= 2, "subcompaction emits multiple SST outputs");

        std::string value;
        lsm::Status s = db.Get(key(20), &value);
        CHECK(s.ok() && value == "baseABCDE",
            "operand split across input SSTs is globally ordered and written once");
        s = db.Get(key(50), &value);
        CHECK(s.ok() && value == "F",
            "right-hand subcompaction partition keeps its metadata");
    }
    {
        lsm::DB reopened(opt);
        reopened.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        std::string value;
        lsm::Status s = reopened.Get(key(20), &value);
        CHECK(s.ok() && value == "baseABCDE",
            "reopen preserves unique Merge metadata after subcompaction");
        s = reopened.Get(key(50), &value);
        CHECK(s.ok() && value == "F",
            "reopen preserves metadata in the right-hand partition");
    }
}

// ---------------- 专项 2c-2: 跨 Subcompaction 分区的 Range Tombstone ----------------
static void TestSubcompactionRangeTombstoneBoundary() {
    std::printf("=== Subcompaction cross-partition range tombstone ===\n");
    TmpDir dir("lsm_integrity_subcompaction_range");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100000;
    opt.level0_trigger = 6;
    opt.bg_interval_ms = 60000; // Keep the six L0 inputs stable until explicit Compact.
    opt.subcompaction_threads = 2;
    opt.max_file_size = 1u << 20;

    const auto key = [](int n) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "subrange%05d", n);
        return std::string(buf);
    };
    {
        lsm::DB db(opt);
        for (int file = 0; file < 5; ++file) {
            bool writes_ok = true;
            for (int n = file * 20; n < 100; ++n) {
                const lsm::Status put =
                    db.Put(key(n), "base-" + std::to_string(file));
                if (!put.ok()) {
                    writes_ok = false;
                    std::printf("  [range-subcompaction] Put failed: %s\n",
                        put.ToString().c_str());
                }
            }
            CHECK(writes_ok, "range subcompaction: write overlapping base versions");
            CHECK(db.Flush().ok(), "range subcompaction: flush base L0 input");
        }
        auto before_delete = db.GetSnapshot();
        CHECK(db.DeleteRange(key(20), key(80)).ok(),
            "range subcompaction: create tombstone spanning partition pivot");
        CHECK(db.Put(key(50), "after-range").ok(),
            "range subcompaction: later Put inside deleted range");
        CHECK(db.Flush().ok(), "range subcompaction: flush tombstone L0 input");

        CHECK(db.Compact().ok(),
            "range subcompaction: compact overlapping L0 inputs");
        std::string level_files;
        CHECK(db.GetProperty("lsm.level-files", &level_files).ok(),
            "range subcompaction: inspect committed output layout");
        size_t l0 = 999, l1 = 0;
        const int parsed = std::sscanf(level_files.c_str(), "L0=%zu\nL1=%zu",
            &l0, &l1);
        CHECK(parsed == 2 && l0 == 0 && l1 >= 2,
            "range subcompaction: compaction emitted multiple L1 partitions");

        std::string value;
        for (int n : {19, 80}) {
            const lsm::Status s = db.Get(key(n), &value);
            const std::string expected = "base-" + std::to_string(n / 20);
            CHECK(s.ok() && value == expected,
                "range subcompaction: half-open boundary keys survive");
        }
        for (int n : {20, 25, 40, 79}) {
            const lsm::Status s = db.Get(key(n), &value);
            CHECK(s.IsNotFound(),
                "range subcompaction: tombstone covers keys in both partitions");
        }
        lsm::Status s = db.Get(key(50), &value);
        CHECK(s.ok() && value == "after-range",
            "range subcompaction: newer Put survives older range tombstone");

        for (int n : {25, 40, 50, 79}) {
            s = db.Get(key(n), &value, before_delete.get());
            const std::string expected = "base-" + std::to_string(n / 20);
            CHECK(s.ok() && value == expected,
                "range subcompaction: pre-delete snapshot retains old values");
        }
        before_delete.reset();
    }
    {
        lsm::DB reopened(opt);
        std::string value;
        CHECK(reopened.Get(key(19), &value).ok() && value == "base-0",
            "range subcompaction: key before lower boundary survives reopen");
        CHECK(reopened.Get(key(80), &value).ok() && value == "base-4",
            "range subcompaction: upper boundary survives reopen");
        CHECK(reopened.Get(key(20), &value).IsNotFound(),
            "range subcompaction: inclusive lower tombstone boundary persists");
        CHECK(reopened.Get(key(25), &value).IsNotFound(),
            "range subcompaction: tombstone persists after reopen");
        CHECK(reopened.Get(key(50), &value).ok() && value == "after-range",
            "range subcompaction: later Put persists after reopen");
    }
}

// ---------------- 专项 3: CompactionFilter 丢弃最新值 + 下层旧值（#3） ----------------
// Filter 丢弃最新值后不写墓碑 → 下层更旧 Put 复活。用户视角：被过滤的 key
// 应整体消失（或按文档语义），不应悄悄取回更旧的值。
struct DropLatestFilter : lsm::CompactionFilter {
    std::atomic<bool> enabled{ false };
    mutable std::atomic<int> target_key_calls{ 0 };
    bool Filter(int, const lsm::Slice& key, const lsm::Slice&) const override {
        if (!enabled.load(std::memory_order_acquire)) return false;
        if (key.compare(lsm::Slice("fk", 2)) != 0) return false;
        target_key_calls.fetch_add(1, std::memory_order_relaxed);
        return true;
    }
    const char* Name() const override { return "DropLatestFilter"; }
};

static void TestCompactionFilterDropLatest() {
    std::printf("=== #3 CompactionFilter 丢弃最新值 + 下层旧值 ===\n");
    TmpDir dir("lsm_integrity_filter");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100;
    opt.level0_trigger = 2;             // two L0 inputs trigger L0 -> L1
    opt.bg_interval_ms = 5000;          // avoid periodic compaction between paired flushes
    auto filter = std::make_shared<DropLatestFilter>();
    opt.compaction_filter = filter;

    lsm::DB db(opt);
    // Phase 1: install the old value in L1 while the filter is disabled.
    CHECK(db.Put("fk", "v1").ok(), "#3 写入旧值 v1");
    CHECK(db.Flush().ok(), "#3 旧值第一轮 Flush");
    CHECK(db.Put("seed_old", "seed").ok(), "#3 建立 L0 触发文件");
    CHECK(db.Flush().ok(), "#3 旧值第二轮 Flush");
    CHECK(db.Compact().ok(), "#3 旧值归并到 L1");
    filter->enabled.store(true, std::memory_order_release);

    // Phase 2: newest value is in L0; the overlapping older L1 value is part of
    // this L0 -> L1 compaction input. Filter only drops the target key "fk".
    CHECK(db.Put("fk", "v2").ok(), "#3 写入待过滤的新值 v2");
    CHECK(db.Flush().ok(), "#3 新值第一轮 Flush");
    CHECK(db.Put("seed_new", "seed").ok(), "#3 建立第二个 L0 文件");
    CHECK(db.Flush().ok(), "#3 新值第二轮 Flush");
    CHECK(db.Compact().ok(), "#3 归并含 fk 的 L0/L1 重叠区间");

    CHECK(filter->target_key_calls.load(std::memory_order_relaxed) > 0,
        "#3 CompactionFilter 确实过滤了目标 key fk");
    std::string value;
    const lsm::Status s = db.Get("fk", &value);
    if (!s.IsNotFound()) {
        std::printf("  [debug] #3 Get status=%s value='%s' target_filter_calls=%d\n",
            s.ToString().c_str(), value.c_str(),
            filter->target_key_calls.load(std::memory_order_relaxed));
    }
    CHECK(s.IsNotFound(),
        "#3 过滤最新值后不能复活 L1 中旧值 v1");
}

// ---------------- 补充: bottommost filter drop + older snapshot ----------------
struct DropAtBottommostFilter : lsm::CompactionFilter {
    mutable std::atomic<int> calls{ 0 };
    bool Filter(int level, const lsm::Slice&, const lsm::Slice&) const override {
        if (level == 1) {
            calls.fetch_add(1, std::memory_order_relaxed);
            return true;
        }
        return false;
    }
    const char* Name() const override { return "DropAtBottommostFilter"; }
};

// ---------------- 补充: 新快照不得插入进行中的 Filter Compaction ----------------
struct BlockingCompactionFilter : lsm::CompactionFilter {
    mutable std::mutex mu;
    mutable std::condition_variable cv;
    mutable bool entered = false;
    mutable bool released = false;

    bool Filter(int level, const lsm::Slice&, const lsm::Slice&) const override {
        if (level != 1) return false;
        std::unique_lock lk(mu);
        entered = true;
        cv.notify_all();
        cv.wait(lk, [this] { return released; });
        return true;
    }
    const char* Name() const override { return "BlockingCompactionFilter"; }

    bool WaitUntilEntered() const {
        std::unique_lock lk(mu);
        return cv.wait_for(lk, std::chrono::seconds(10), [this] { return entered; });
    }
    void Release() const {
        {
            std::lock_guard lk(mu);
            released = true;
        }
        cv.notify_all();
    }
};

static void TestSnapshotCreationDuringCompactionFilter() {
    std::printf("=== Snapshot registration vs in-flight CompactionFilter ===\n");
    TmpDir dir("lsm_integrity_snapshot_compaction_gate");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.max_levels = 2;                 // L1 is bottommost.
    opt.memtable_entries = 100;
    opt.level0_trigger = 2;
    opt.bg_interval_ms = 5000;
    auto filter = std::make_shared<BlockingCompactionFilter>();
    opt.compaction_filter = filter;

    lsm::DB db(opt);
    CHECK(db.Put("race-key", "old").ok(), "snapshot/compaction establish old value");
    CHECK(db.Flush().ok(), "snapshot/compaction flush old value");
    CHECK(db.Put("race-key", "new").ok(), "snapshot/compaction establish new value");
    CHECK(db.Flush().ok(), "snapshot/compaction flush new value");

    // Flush scheduling may start background compaction. Wait for the filter itself,
    // a deterministic point after active snapshots were sampled.
    const bool filter_entered = filter->WaitUntilEntered();
    CHECK(filter_entered, "blocking CompactionFilter entered");
    if (!filter_entered) {
        filter->Release();
        (void)db.Compact();
        return;
    }

    std::promise<void> snapshot_thread_started;
    auto snapshot_started = snapshot_thread_started.get_future();
    auto snapshot_future = std::async(std::launch::async, [&db, &snapshot_thread_started] {
        snapshot_thread_started.set_value();
        return db.GetSnapshot();
    });
    // Ensure the worker has started before measuring whether GetSnapshot is gated.
    snapshot_started.wait();
    const bool snapshot_was_blocked =
        snapshot_future.wait_for(std::chrono::milliseconds(50)) == std::future_status::timeout;

    filter->Release();
    // The background compaction releases the shared gate when its commit finishes;
    // waiting on the future observes that exact boundary without scheduling another
    // compaction while an exclusive snapshot registration is already queued.
    auto snap = snapshot_future.get();
    CHECK(snapshot_was_blocked,
        "GetSnapshot waits while compaction has sampled active snapshots");
    std::string value;
    const lsm::Status s = db.Get("race-key", &value, snap.get());
    CHECK(s.IsNotFound(),
        "snapshot created after filter commit observes the post-compaction deletion");
}

static void TestCompactionFilterSnapshotPreservation() {
    std::printf("=== CompactionFilter bottommost + older snapshot ===\n");
    TmpDir dir("lsm_integrity_filter_snapshot");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.max_levels = 2;                 // L1 is the bottommost level.
    opt.memtable_entries = 100;
    opt.level0_trigger = 2;
    opt.bg_interval_ms = 5000;
    auto filter = std::make_shared<DropAtBottommostFilter>();
    opt.compaction_filter = filter;

    lsm::DB db(opt);
    CHECK(db.Put("snap-filter", "old-value").ok(), "bottommost filter test old value Put");
    CHECK(db.Flush().ok(), "bottommost filter test flush old value");
    auto snap = db.GetSnapshot();
    CHECK(db.Put("snap-filter", "new-value").ok(), "bottommost filter test new value Put");
    CHECK(db.Flush().ok(), "bottommost filter test flush new value");
    CHECK(db.Compact().ok(), "bottommost filter test bottommost compaction");

    CHECK(filter->calls.load(std::memory_order_relaxed) > 0,
        "bottommost CompactionFilter actually ran");
    std::string value;
    lsm::Status current = db.Get("snap-filter", &value);
    CHECK(current.IsNotFound(),
        "filtered current value remains deleted despite retained snapshot history");
    lsm::Status old = db.Get("snap-filter", &value, snap.get());
    CHECK(old.ok() && value == "old-value",
        "older snapshot still reads the value it observed before the filter drop");
}

// ---------------- 补充: Meta range tombstone prefix index 与格式校验 ----------------
static void TestMetaRangeTombstoneIndex() {
    std::printf("=== Meta range tombstone prefix index ===\n");
    lsm::MetaBlockBuilder builder;
    builder.AddRangeTombstone({ "", "a", 200000 });
    builder.AddRangeTombstone({ "a", "zzzz", 100000 });
    for (int i = 0; i < 4096; ++i) {
        char begin[32], end[32];
        std::snprintf(begin, sizeof(begin), "r%05d", i);
        std::snprintf(end, sizeof(end), "r%05d", i + 1);
        builder.AddRangeTombstone({ begin, end, static_cast<uint64_t>(i + 1) });
    }

    const std::string payload = builder.Finish();
    lsm::MetaBlockReader reader{lsm::Slice(payload)};
    CHECK(reader.Valid(), "meta index: valid sorted tombstones parse");
    if (reader.Valid()) {
        CHECK(reader.IsCoveredByRangeTombstone(lsm::Slice(""), 300000) == 200000,
            "meta index: empty key and half-open lower boundary");
        CHECK(reader.IsCoveredByRangeTombstone(lsm::Slice("r02000"), 5000) == 2001,
            "meta index: snapshot excludes newer overlapping tombstone");
        CHECK(reader.IsCoveredByRangeTombstone(lsm::Slice("r02000"), 200000) == 100000,
            "meta index: overlapping long interval wins by maximum sequence");
        CHECK(reader.IsCoveredByRangeTombstone(lsm::Slice("zzzz"), 300000) == 0,
            "meta index: upper boundary is exclusive");
    }

    lsm::MetaBlockBuilder disjoint_builder;
    for (int i = 0; i < 4096; ++i) {
        char begin[32], end[32];
        std::snprintf(begin, sizeof(begin), "d%05d", i);
        std::snprintf(end, sizeof(end), "d%05d", i + 1);
        disjoint_builder.AddRangeTombstone({ begin, end, static_cast<uint64_t>(i + 1) });
    }
    const std::string disjoint_payload = disjoint_builder.Finish();
    lsm::MetaBlockReader disjoint_reader{lsm::Slice(disjoint_payload)};
    CHECK(disjoint_reader.Valid() &&
          disjoint_reader.IsCoveredByRangeTombstone(lsm::Slice("zzzz"), 10000) == 0,
        "meta index: disjoint intervals terminate at prefix maximum end");

    lsm::MetaBlockBuilder unsorted;
    unsorted.AddRangeTombstone({ "z", "zz", 2 });
    unsorted.AddRangeTombstone({ "a", "b", 1 });
    const std::string unsorted_payload = unsorted.Finish();
    lsm::MetaBlockReader unsorted_reader{lsm::Slice(unsorted_payload)};
    CHECK(!unsorted_reader.Valid(),
        "meta index: reject unsorted tombstones required by binary search");

    lsm::MetaBlockBuilder invalid_range;
    invalid_range.AddRangeTombstone({ "b", "a", 1 });
    const std::string invalid_range_payload = invalid_range.Finish();
    lsm::MetaBlockReader invalid_range_reader{lsm::Slice(invalid_range_payload)};
    CHECK(!invalid_range_reader.Valid(),
        "meta index: reject empty or reversed half-open intervals");

    lsm::MetaBlockBuilder zero_sequence;
    zero_sequence.AddRangeTombstone({ "a", "b", 0 });
    const std::string zero_sequence_payload = zero_sequence.Finish();
    lsm::MetaBlockReader zero_sequence_reader{lsm::Slice(zero_sequence_payload)};
    CHECK(!zero_sequence_reader.Valid(),
        "meta index: reject reserved zero sequence numbers");

    lsm::MetaBlockBuilder unsorted_operands;
    unsorted_operands.AddMergeOperand({ "k", "new", 2 });
    unsorted_operands.AddMergeOperand({ "k", "old", 3 });
    const std::string unsorted_operands_payload = unsorted_operands.Finish();
    lsm::MetaBlockReader unsorted_operands_reader{lsm::Slice(unsorted_operands_payload)};
    CHECK(!unsorted_operands_reader.Valid(),
        "meta index: reject operands not ordered newest-first per key");

    lsm::MetaBlockBuilder invalid_operand_sequence;
    invalid_operand_sequence.AddMergeOperand({ "k", "bad", 0 });
    const std::string invalid_operand_payload = invalid_operand_sequence.Finish();
    lsm::MetaBlockReader invalid_operand_reader{lsm::Slice(invalid_operand_payload)};
    CHECK(!invalid_operand_reader.Valid(),
        "meta index: reject reserved zero sequence on merge operands");

    lsm::MetaBlockBuilder duplicate_operand_sequence;
    duplicate_operand_sequence.AddMergeOperand({ "k", "first", 7 });
    duplicate_operand_sequence.AddMergeOperand({ "k", "second", 7 });
    const std::string duplicate_operand_payload = duplicate_operand_sequence.Finish();
    lsm::MetaBlockReader duplicate_operand_reader{lsm::Slice(duplicate_operand_payload)};
    CHECK(!duplicate_operand_reader.Valid(),
        "meta index: reject duplicate sequence numbers for one merge key");
}

// ---------------- 专项 4: DeleteRange 多轮 compaction 不复活（#4） ----------------
static void TestDeleteRangePersistent() {
    std::printf("=== #4 DeleteRange 多轮 compaction 不复活 ===\n");
    TmpDir dir("lsm_integrity_delrange");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 150;
    opt.level0_trigger = 2;
    Model m;
    {
        lsm::DB db(opt);
        int runtime_bad = 0;
        for (int i = 0; i < 200; ++i) {
            const std::string k = "r" + std::to_string(i);
            const lsm::Status st = db.Put(k, "v");
            if (st.ok()) m.Put(k, "v");
            else { ++runtime_bad; std::printf("  [range] Put failed: %s\n", st.ToString().c_str()); }
        }
        const lsm::Status range_status = db.DeleteRange("r0", "r200");
        if (range_status.ok()) m.DeleteRange("r0", "r200");
        else { ++runtime_bad; std::printf("  [range] DeleteRange failed: %s\n", range_status.ToString().c_str()); }
        for (int round = 0; round < 5; ++round) {
            const lsm::Status flush = db.Flush();
            if (!flush.ok()) { ++runtime_bad; std::printf("  [range] Flush failed: %s\n", flush.ToString().c_str()); }
            const lsm::Status compact = db.Compact();
            if (!compact.ok()) { ++runtime_bad; std::printf("  [range] Compact failed: %s\n", compact.ToString().c_str()); }
        }
        // 功能面：删除持久、不复活。
        const int bad = VerifyAll(db, m, "#4 多轮 compact");
        CHECK(bad == 0 && runtime_bad == 0, "#4 DeleteRange 多轮 compaction 后不复活（功能面）");
    }
    {
        lsm::DB db2(opt);
        const int bad = VerifyAll(db2, m, "#4 重开");
        CHECK(bad == 0, "#4 重开后删除仍持久");
    }
}

// ---------------- 专项 5: 迭代器 seq 过滤正向验证（#5 的侧面） ----------------
// 名称与范围修正（评估人审查）：本场景只验证「创建迭代器后写入的键（seq >
// 迭代器 seq）不可见」= seq 过滤的正常行为——文档缺陷 #5 的精确场景是「写者
// 已取号（seq ≤ 迭代器 seq）但尚未插入 memtable 的空洞窗口」，需要库侧
// 「取号后暂停」钩子才能确定性触发，本程序尚未覆盖（留待二期），不得宣称
// 覆盖 #5 缺陷。
static void TestIteratorFrozenView() {
    std::printf("=== #5 迭代器 seq 过滤正向验证（空洞窗口留待二期） ===\n");
    TmpDir dir("lsm_integrity_iter");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 1 << 20;       // 大 memtable：写都进 mutable
    opt.immutable_stop_threshold = 64;
    lsm::DB db(opt);
    Model m;
    int setup_errors = 0;
    for (int i = 0; i < 500; ++i) {
        const std::string k = "base_" + std::to_string(i);
        const lsm::Status st = db.Put(k, "v");
        if (st.ok()) m.Put(k, "v");
        else { ++setup_errors; std::printf("  [iterator] setup Put failed: %s\n", st.ToString().c_str()); }
    }
    const lsm::Status baseline_flush = db.Flush();
    if (!baseline_flush.ok()) {
        ++setup_errors;
        std::printf("  [iterator] baseline Flush failed: %s\n", baseline_flush.ToString().c_str());
    }
    CHECK(setup_errors == 0, "#5 迭代器基线写入与 Flush 成功");
    // 创建全量与前缀迭代器（均应固定创建时的连续完成水位）。
    auto it = db.NewIterator();
    auto prefix_it = db.NewPrefixIterator("base_");
    std::atomic<bool> stop{ false };
    std::atomic<int> writer_errors{ 0 };
    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&, t] {
            std::mt19937 r(100 + t);
            while (!stop.load(std::memory_order_acquire)) {
                const std::string k = "base_new_" + std::to_string(t) + "_" + std::to_string(r() % 2000);
                if (!db.Put(k, "nv").ok()) writer_errors.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    stop.store(true, std::memory_order_release);
    for (auto& w : writers) w.join();
    // 迭代器遍历：看到的键必须 == 创建时点模型（创建后写入的键不可见）。
    it->SeekToFirst();
    std::map<std::string, std::string> actual;
    bool iterator_order_ok = true;
    std::string previous;
    bool have_previous = false;
    while (it->Valid()) {
        const std::string key(it->Key().data(), it->Key().size());
        const std::string value(it->Value().data(), it->Value().size());
        if (have_previous && !(previous < key)) iterator_order_ok = false;
        if (!actual.emplace(key, value).second) iterator_order_ok = false;
        previous = key;
        have_previous = true;
        it->Next();
    }
    if (!it->status().ok()) iterator_order_ok = false;
    bool frozen_ok = iterator_order_ok && setup_errors == 0;
    std::string stray;
    for (const auto& kv : actual) {
        auto mit = m.kv.find(kv.first);
        if (mit == m.kv.end()) { frozen_ok = false; stray = kv.first; break; }
        if (mit->second != kv.second) { frozen_ok = false; stray = kv.first; break; }
    }
    for (const auto& kv : m.kv) {
        if (actual.find(kv.first) == actual.end()) { frozen_ok = false; stray = kv.first; break; }
    }
    CHECK(frozen_ok, "#5 创建后写入的键不可见、顺序严格且无重复（seq 过滤正常）");

    std::map<std::string, std::string> prefix_actual;
    std::string prefix_previous;
    bool prefix_order_ok = true;
    bool prefix_have_previous = false;
    while (prefix_it->Valid()) {
        const std::string key(prefix_it->Key().data(), prefix_it->Key().size());
        const std::string value(prefix_it->Value().data(), prefix_it->Value().size());
        if (prefix_have_previous && !(prefix_previous < key)) prefix_order_ok = false;
        if (key.compare(0, 5, "base_") != 0) prefix_order_ok = false;
        if (!prefix_actual.emplace(key, value).second) prefix_order_ok = false;
        prefix_previous = key;
        prefix_have_previous = true;
        prefix_it->Next();
    }
    if (!prefix_it->status().ok()) prefix_order_ok = false;
    size_t expected_prefix_count = 0;
    for (const auto& kv : m.kv) {
        if (kv.first.compare(0, 5, "base_") != 0) continue;
        ++expected_prefix_count;
        const auto found = prefix_actual.find(kv.first);
        if (found == prefix_actual.end() || found->second != kv.second)
            prefix_order_ok = false;
    }
    CHECK(prefix_order_ok && prefix_actual.size() == expected_prefix_count,
        "#5 并发写期间前缀迭代器保持固定键集、严格顺序且无重复");
    CHECK(writer_errors.load() == 0, "#5 并发写无错误");
}

// ---------------- 专项 6: SST 元数据篡改（#6） ----------------
// 篡改 footer 索引偏移、Meta payload 和 DataBlock 字节，期望读端响亮报错；
// 当前用例不声称覆盖压缩类型 trailer 字节的精确篡改。
static void CorruptByte(const std::string& path, uint64_t off, uint8_t v) {
    FILE* f = fopen(path.c_str(), "r+b");
    if (!f) return;
    fseek(f, (long)off, SEEK_SET);
    fwrite(&v, 1, 1, f);
    fclose(f);
}
static bool FlipByte(const std::string& path, uint64_t off) {
    FILE* f = fopen(path.c_str(), "r+b");
    if (!f) return false;
    bool ok = false;
    if (fseek(f, static_cast<long>(off), SEEK_SET) == 0) {
        uint8_t b = 0;
        if (fread(&b, 1, 1, f) == 1) {
            b ^= 0xFF;
            ok = fseek(f, static_cast<long>(off), SEEK_SET) == 0 &&
                fwrite(&b, 1, 1, f) == 1;
        }
    }
    fclose(f);
    return ok;
}

static void TestSstMetadataCorruption() {
    std::printf("=== #6 SST 元数据篡改 ===\n");
    // 场景 A：footer 的 index_off 低字节翻转——把索引偏移扰动 ±255。
    // 评估人审查注明: 该扰动大概率被 InRange 越界检查拦成 Corruption（响亮），
    // 「指向另一合法块静默错读」的精确场景未覆盖（需解析块布局精确构造）——
    // 本场景验证的是「footer 偏移越界被响亮拦截」，不是「静默错读」。
    {
        TmpDir dir("lsm_integrity_ctype");
        lsm::Options opt;
        opt.db_path = dir.Str();
        opt.compression = lsm::CompressionType::kLZ4;
        opt.memtable_entries = 100;
        {
            lsm::DB db(opt);
            CHECK(db.Put("ck", "value").ok(), "#6 footer fixture Put 成功");
            CHECK(db.Flush().ok(), "#6 footer fixture Flush 成功");
        }
        bool flipped = false;
        for (auto& e : fs::directory_iterator(dir.p)) {
            if (e.path().extension() != ".sst") continue;
            const uint64_t sz = fs::file_size(e.path());
            if (sz < lsm::kFooterSize) continue;
            flipped = FlipByte(e.path().string(), sz - lsm::kFooterSize + 7) || flipped;
        }
        CHECK(flipped, "#6 footer 测试确实改写了 SST 索引偏移字节");
        bool silent_bad = false;
        std::string err;
        {
            try {
                lsm::DB db2(opt);
                std::string v;
                lsm::Status s = db2.Get("ck", &v);
                // 可接受：Corruption（响亮）或正确值；静默 NotFound/错值 = 缺陷。
                if (s.ok() && v == "value") { /* 正确结果 */ }
                else if (s.IsCorruption()) { /* 期望的响亮失败 */ }
                else { silent_bad = true; err = "静默结果: " + s.ToString(); }
            } catch (const std::exception& e) {
                // 打开即 Corruption 抛异常 = 响亮失败，可接受（非静默）。
            }
        }
        CHECK_BUG(silent_bad,
            "#6 footer 偏移篡改不应静默错读",
            err);
    }
    // 场景 B：确实写出 Merge meta block，再翻转 payload 字节。
    // 新格式含 CRC32C trailer；损坏的 meta 必须在 SST 打开阶段被拒绝。
    {
        TmpDir dir("lsm_integrity_meta");
        lsm::Options opt;
        opt.db_path = dir.Str();
        opt.memtable_entries = 100;
        {
            lsm::DB db(opt);
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            CHECK(db.Put("mk", "base").ok(), "#6 meta fixture base Put 成功");
            CHECK(db.Merge("mk", "operand").ok(), "#6 meta fixture Merge 成功");
            CHECK(db.Flush().ok(), "#6 创建带 Merge meta 的 SST");
        }
        bool flipped = false;
        for (auto& e : fs::directory_iterator(dir.p)) {
            if (e.path().extension() != ".sst") continue;
            const std::string p = e.path().string();
            const uint64_t sz = fs::file_size(e.path());
            if (sz < lsm::kFooterSize) continue;
            uint32_t meta_off = 0, meta_size = 0;
            FILE* f = fopen(p.c_str(), "rb");
            if (!f) continue;
            if (fseek(f, static_cast<long>(sz - lsm::kFooterSize + 36), SEEK_SET) == 0 &&
                fread(&meta_off, 4, 1, f) == 1 &&
                fread(&meta_size, 4, 1, f) == 1) {
                fclose(f);
                if (meta_off != 0 && meta_size > 0)
                    flipped = FlipByte(p, static_cast<uint64_t>(meta_off) + 1) || flipped;
            } else {
                fclose(f);
            }
        }
        CHECK(flipped, "#6 测试确实翻转了真实 meta payload 字节");
        bool rejected = false;
        std::string reject_reason;
        try {
            lsm::DB db2(opt);
            std::string value;
            const lsm::Status status = db2.Get("mk", &value);
            rejected = status.IsCorruption();
            reject_reason = status.ToString();
        } catch (const std::exception& e) {
            rejected = true;
            reject_reason = e.what();
        }
        CHECK(rejected, std::string("#6 meta CRC 损坏必须响亮拒绝: ") + reject_reason);
    }
    // 场景 C：数据块字节翻转的正向验证——块 CRC 应响亮拦截（防回归）。
    // 评估人审查更正: 原「4096=压缩类型字节」近似不成立（LZ4 压缩 6000 个
    // 'x' 后块体极小，类型字节紧跟块体，非固定 4096）——类型字节的精确
    // 篡改需解析块布局，留待二期；本场景改为翻数据区内部字节，验证块 CRC。
    {
        TmpDir dir("lsm_integrity_type");
        lsm::Options opt;
        opt.db_path = dir.Str();
        opt.compression = lsm::CompressionType::kLZ4;
        opt.block_size = 4096;
        opt.memtable_entries = 100;
        {
            lsm::DB db(opt);
            CHECK(db.Put("tk", std::string(6000, 'x')).ok(), "#6 DataBlock fixture Put 成功");
            CHECK(db.Flush().ok(), "#6 DataBlock fixture Flush 成功");
        }
        bool flipped = false;
        for (auto& e : fs::directory_iterator(dir.p)) {
            if (e.path().extension() != ".sst") continue;
            flipped = FlipByte(e.path().string(), 16) || flipped; // 第一块块体内部字节翻转
        }
        CHECK(flipped, "#6 DataBlock 测试确实翻转了 SST 字节");
        bool silent_bad = false;
        std::string err;
        {
            try {
                lsm::DB db2(opt);
                std::string v;
                lsm::Status s = db2.Get("tk", &v);
                // 期望：块 CRC 发现 → Corruption（或正确值）。
                if (s.ok() && v == std::string(6000, 'x')) { /* 正确结果 */ }
                else if (s.IsCorruption()) { /* 期望 */ }
                else { silent_bad = true; err = "静默结果: " + s.ToString(); }
            } catch (const std::exception&) {
                // 打开 Corruption 抛异常 = 响亮失败，可接受。
            }
        }
        CHECK_BUG(silent_bad,
            "#6 数据块字节翻转应被块 CRC 响亮拦截",
            err);
    }
}


struct SstIndexFixture {
    fs::path path;
    std::string bytes;
    uint64_t index_off = 0;
    uint64_t index_size = 0;
    std::vector<size_t> entry_offsets;
    std::vector<uint32_t> key_lengths;
};

static bool LoadSstIndexFixture(const fs::path& dir, SstIndexFixture* out) {
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().extension() != ".sst") continue;
        std::ifstream in(entry.path(), std::ios::binary);
        if (!in) return false;
        std::string bytes((std::istreambuf_iterator<char>(in)),
            std::istreambuf_iterator<char>());
        if (bytes.size() < lsm::kFooterSize) return false;

        const size_t footer = bytes.size() - lsm::kFooterSize;
        uint64_t index_off = 0, index_size = 0;
        std::memcpy(&index_off, bytes.data() + footer, sizeof(index_off));
        std::memcpy(&index_size, bytes.data() + footer + 8, sizeof(index_size));
        if (index_off > footer || index_size != footer - index_off ||
            index_size > bytes.size() - static_cast<size_t>(index_off))
            return false;

        std::vector<size_t> offsets;
        std::vector<uint32_t> key_lengths;
        size_t pos = static_cast<size_t>(index_off);
        const size_t end = pos + static_cast<size_t>(index_size);
        while (pos < end) {
            if (end - pos < 20) return false;
            uint32_t klen = 0;
            std::memcpy(&klen, bytes.data() + pos, sizeof(klen));
            if (static_cast<uint64_t>(klen) > end - pos - 20) return false;
            offsets.push_back(pos);
            key_lengths.push_back(klen);
            pos += 20 + static_cast<size_t>(klen);
        }
        if (pos != end || offsets.size() < 2) return false;

        out->path = entry.path();
        out->bytes = std::move(bytes);
        out->index_off = index_off;
        out->index_size = index_size;
        out->entry_offsets = std::move(offsets);
        out->key_lengths = std::move(key_lengths);
        return true;
    }
    return false;
}

static bool WriteWholeFile(const fs::path& path, const std::string& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) return false;
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    out.close();
    return out.good();
}

static bool CreateMultiBlockIndexFixture(const TmpDir& dir, lsm::Options* opt) {
    opt->db_path = dir.Str();
    opt->memtable_entries = 100000;
    opt->memtable_bytes = 64ull * 1024 * 1024;
    opt->block_size = 256;
    opt->level0_trigger = 1000;
    opt->bg_interval_ms = 60000;
    {
        lsm::DB db(*opt);
        const std::string value(1024, 'v');
        for (int i = 0; i < 48; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "index-key-%04d", i);
            const lsm::Status status = db.Put(key, value);
            if (!status.ok()) return false;
        }
        if (!db.Flush().ok()) return false;
    }
    return true;
}

// The footer and block-handle array are not checksummed. They must be
// structurally self-consistent before point-read binary search can trust them.
static void TestSstIndexLayoutCorruption() {
    std::printf("=== SST Index structural integrity ===\n");

    {
        TmpDir dir("lsm_integrity_index_gap");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt),
            "Index-gap fixture creates and flushes multi-block SST");
        SstIndexFixture fixture;
        const bool loaded = LoadSstIndexFixture(dir.p, &fixture);
        CHECK(loaded && fixture.entry_offsets.size() >= 2,
            "Index-gap fixture exposes at least two complete index entries");
        if (loaded && fixture.entry_offsets.size() >= 2) {
            const uint32_t last_klen = fixture.key_lengths.back();
            const uint64_t last_record_size = 20ull + last_klen;
            const size_t footer = fixture.bytes.size() - lsm::kFooterSize;
            const uint64_t shortened = fixture.index_size - last_record_size;
            std::memcpy(fixture.bytes.data() + footer + 8,
                &shortened, sizeof(shortened));
            CHECK(WriteWholeFile(fixture.path, fixture.bytes),
                "Index-gap corruption writes a whole-entry-short Index size");
            CHECK(!lsm::TableReader::Open(fixture.path.string(), nullptr),
                "single-file Open rejects an Index region that leaves unowned bytes before Footer");

            bool rejected = false;
            try {
                lsm::DB reopened(opt);  // Startup uses the OpenBatch reader path.
            } catch (const std::exception&) {
                rejected = true;
            }
            CHECK(rejected,
                "OpenBatch rejects an Index region that leaves unowned bytes before Footer");
        }
    }

    {
        TmpDir dir("lsm_integrity_index_duplicate_separator");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt),
            "Index-separator fixture creates and flushes multi-block SST");
        SstIndexFixture fixture;
        const bool loaded = LoadSstIndexFixture(dir.p, &fixture);
        CHECK(loaded && fixture.entry_offsets.size() >= 2 &&
              fixture.key_lengths[0] == fixture.key_lengths[1],
            "Index-separator fixture has two same-length separator keys");
        if (loaded && fixture.entry_offsets.size() >= 2 &&
            fixture.key_lengths[0] == fixture.key_lengths[1]) {
            const size_t first_key = fixture.entry_offsets[0] + 20;
            const size_t second_key = fixture.entry_offsets[1] + 20;
            const size_t key_size = fixture.key_lengths[0];
            std::memcpy(fixture.bytes.data() + second_key,
                fixture.bytes.data() + first_key, key_size);
            CHECK(WriteWholeFile(fixture.path, fixture.bytes),
                "Index-separator corruption duplicates a later separator key");
            CHECK(!lsm::TableReader::Open(fixture.path.string(), nullptr),
                "single-file Open rejects duplicate/non-increasing internal-key separators");

            bool rejected = false;
            try {
                lsm::DB reopened(opt);
            } catch (const std::exception&) {
                rejected = true;
            }
            CHECK(rejected,
                "OpenBatch rejects duplicate/non-increasing internal-key separators");
        }
    }

    {
        TmpDir dir("lsm_integrity_index_separator_semantics");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt),
            "Index-separator semantic fixture creates and flushes multi-block SST");
        SstIndexFixture fixture;
        const bool loaded = LoadSstIndexFixture(dir.p, &fixture);
        CHECK(loaded && fixture.entry_offsets.size() >= 2,
            "Index-separator semantic fixture exposes multiple blocks");
        if (loaded && fixture.entry_offsets.size() >= 2) {
            auto original = lsm::TableReader::Open(fixture.path.string(), nullptr);
            CHECK(original && original->ValidateFullIntegrity().ok(),
                "full SST verifier accepts matching index separators and data blocks");
            original.reset();

            const size_t first_key_offset = fixture.entry_offsets[0] + 20;
            const size_t second_key_offset = fixture.entry_offsets[1] + 20;
            const uint32_t first_key_length = fixture.key_lengths[0];
            if (first_key_length == fixture.key_lengths[1] &&
                first_key_length >= 8) {
                const std::string first_key(
                    fixture.bytes.data() + first_key_offset, first_key_length);
                const lsm::Slice first_ikey(first_key);
                const std::string wrong_separator = lsm::MakeInternalKey(
                    std::string(first_ikey.data(), first_ikey.size() - 8),
                    lsm::SeqOf(first_ikey), lsm::ValueType::kDeletion);
                CHECK(wrong_separator.size() == fixture.key_lengths[1],
                    "semantic corruption preserves separator key length");
                if (wrong_separator.size() == fixture.key_lengths[1]) {
                    std::memcpy(fixture.bytes.data() + second_key_offset,
                        wrong_separator.data(), wrong_separator.size());
                    // Q2: index 区已有 CRC。此处篡改的是「有序但内容错误的
                    // separator」，须重算 index CRC，才能让「正常打开（CRC+
                    // 结构校验）接受、全量扫描（separator↔块首键逻辑校验）
                    // 拒绝」这一语义覆盖继续成立——否则 CRC 会在打开时先拦截。
                    const uint32_t index_crc = lsm::CRC32C::Compute(
                        fixture.bytes.data() + fixture.index_off, fixture.index_size);
                    const size_t index_crc_offset =
                        fixture.bytes.size() - lsm::kFooterSize + 48;
                    std::memcpy(fixture.bytes.data() + index_crc_offset,
                        &index_crc, sizeof(index_crc));
                    CHECK(WriteWholeFile(fixture.path, fixture.bytes),
                        "semantic corruption writes an ordered but incorrect separator");

                    auto structurally_opened =
                        lsm::TableReader::Open(fixture.path.string(), nullptr);
                    CHECK(static_cast<bool>(structurally_opened),
                        "normal SST open accepts structurally valid separator metadata");
                    if (structurally_opened) {
                        const lsm::Status full_check =
                            structurally_opened->ValidateFullIntegrity();
                        CHECK(full_check.IsCorruption(),
                            "full verifier detects a separator that is not the block's first key");
                    }
                }
            } else {
                CHECK(false,
                    "semantic corruption fixture requires equal-length index separators");
            }
        }
    }

    {
        TmpDir dir("lsm_integrity_index_duplicate_handle");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt),
            "Index-handle fixture creates and flushes multi-block SST");
        SstIndexFixture fixture;
        const bool loaded = LoadSstIndexFixture(dir.p, &fixture);
        CHECK(loaded && fixture.entry_offsets.size() >= 2,
            "Index-handle fixture exposes at least two block handles");
        if (loaded && fixture.entry_offsets.size() >= 2) {
            uint64_t first_block_offset = 0;
            std::memcpy(&first_block_offset,
                fixture.bytes.data() + fixture.entry_offsets[0] + 4,
                sizeof(first_block_offset));
            std::memcpy(fixture.bytes.data() + fixture.entry_offsets[1] + 4,
                &first_block_offset, sizeof(first_block_offset));
            CHECK(WriteWholeFile(fixture.path, fixture.bytes),
                "Index-handle corruption aliases the second handle to the first block");
            CHECK(!lsm::TableReader::Open(fixture.path.string(), nullptr),
                "single-file Open rejects overlapping/non-contiguous data block handles");

            bool rejected = false;
            try {
                lsm::DB reopened(opt);
            } catch (const std::exception&) {
                rejected = true;
            }
            CHECK(rejected,
                "OpenBatch rejects overlapping/non-contiguous data block handles");
        }
    }
}

// A valid index can have increasing block-first separators while the final
// key in one block sorts after the first key in the next. Binary search then
// routes the earlier block's tail key into the later block and hides it.
static void TestSstFullIntegrityAcrossBlockBoundaries() {
    std::printf("=== SST cross-block key ordering integrity ===\n");
    TmpDir dir("lsm_integrity_cross_block_order");
    lsm::Options opt;
    opt.block_size = 34;  // Two short entries per data block for 1-byte user keys.
    opt.use_bloom = false;

    const fs::path path = dir.p / "900.sst";
    {
        lsm::TableBuilder builder(path.string(), opt);
        const std::string value = "v";
        for (const char* user_key : {"a", "z", "c", "d"}) {
            const std::string ikey = lsm::MakeInternalKey(
                user_key, 1, lsm::ValueType::kValue);
            builder.Add(lsm::Slice(ikey), lsm::Slice(value));
        }
        CHECK(builder.NumEntries() == 4,
            "cross-block fixture adds four valid internal-key records");
        CHECK(builder.Finish().ok(),
            "cross-block fixture writes a structurally valid two-block SST");
    }

    SstIndexFixture fixture;
    const bool loaded = LoadSstIndexFixture(dir.p, &fixture);
    CHECK(loaded && fixture.entry_offsets.size() == 2,
        "cross-block fixture has exactly two independently sorted blocks");
    auto reader = lsm::TableReader::Open(path.string(), nullptr);
    CHECK(static_cast<bool>(reader),
        "normal SST open accepts ordered separators and valid block handles");
    if (reader) {
        const lsm::Status full = reader->ValidateFullIntegrity();
        CHECK(full.IsCorruption() &&
              full.ToString().find("blocks overlap or regress") != std::string::npos,
            "full verifier rejects block 1 tail key z sorting after block 2 first key c");
    }
}

// The offline verifier must bypass a warm block cache; otherwise it can
// validate an old in-memory Block after the underlying SST bytes were damaged.
static void TestFullIntegrityBypassesBlockCache() {
    std::printf("=== SST full integrity bypasses block cache ===\n");
    TmpDir dir("lsm_integrity_bypass_cache");
    lsm::Options opt;
    opt.block_size = 34;
    opt.use_bloom = false;
    const fs::path path = dir.p / "901.sst";
    {
        lsm::TableBuilder builder(path.string(), opt);
        const std::string value = "v";
        for (const char* user_key : {"a", "b", "c", "d"}) {
            const std::string ikey = lsm::MakeInternalKey(
                user_key, 1, lsm::ValueType::kValue);
            builder.Add(lsm::Slice(ikey), lsm::Slice(value));
        }
        CHECK(builder.Finish().ok(), "cache bypass fixture SST built");
    }

    auto cache = std::make_shared<lsm::ShardedLRUCache>(1u << 20, 0);
    {
        auto warm = lsm::TableReader::Open(path.string(), cache);
        CHECK(static_cast<bool>(warm), "cache bypass fixture reader opens");
        if (warm) {
            const auto result = warm->Get(lsm::Slice("a"));
            CHECK(result.status.ok() && result.found,
                "point read warms the first data block in shared cache");
        }
    }

    bool damaged = false;
    {
        std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
        char byte = 0;
        if (file.read(&byte, 1)) {
            byte ^= 0x01;
            file.seekp(0);
            file.write(&byte, 1);
            file.flush();
            damaged = file.good();
        }
    }
    CHECK(damaged, "fixture mutates on-disk data block after warming cache");

    auto reader = lsm::TableReader::Open(path.string(), cache);
    CHECK(static_cast<bool>(reader), "damaged SST footer/index still open for full scan");
    if (reader) {
        const lsm::Status status = reader->ValidateFullIntegrity();
        CHECK(status.IsCorruption() &&
              status.ToString().find("checksum mismatch") != std::string::npos,
            "full integrity scan rereads disk and detects damage despite warm cache");
    }
}

// Full verification must reread MetaBlock bytes even if normal reads already
// parsed and cached the tombstone/operand vectors in this TableReader.
static void TestFullIntegrityBypassesMetaCache() {
    std::printf("=== SST full integrity bypasses MetaBlock cache ===\n");
    TmpDir dir("lsm_integrity_bypass_meta_cache");
    lsm::Options opt;
    opt.db_path = dir.p.generic_string();
    std::string sst_path;
    {
        lsm::DB db(opt);
        CHECK(db.Put("a", "one").ok(), "meta cache fixture point value");
        CHECK(db.DeleteRange("b", "d").ok(), "meta cache fixture range tombstone");
        CHECK(db.Flush().ok(), "meta cache fixture flush");
    }
    for (const auto& entry : fs::directory_iterator(dir.p)) {
        if (entry.path().extension() == ".sst") {
            sst_path = entry.path().string();
            break;
        }
    }
    CHECK(!sst_path.empty(), "meta cache fixture SST exists");
    if (sst_path.empty()) return;

    auto reader = lsm::TableReader::Open(sst_path, nullptr);
    CHECK(static_cast<bool>(reader), "meta cache fixture reader opens");
    if (!reader) return;
    const auto* tombstones = reader->MetaRangeTombstones();
    CHECK(tombstones && !tombstones->empty(),
        "normal read path parses and warms MetaBlock");

    uint32_t meta_off = 0;
    uint32_t meta_size = 0;
    bool damaged = false;
    {
        std::fstream file(sst_path, std::ios::in | std::ios::out | std::ios::binary);
        file.seekg(0, std::ios::end);
        const auto length = file.tellg();
        if (length >= std::streamoff(lsm::kFooterSize)) {
            file.seekg(length - std::streamoff(16) /* meta_off/meta_size 位于 52B footer 的 [36..43]，即尾前 16B */);
            file.read(reinterpret_cast<char*>(&meta_off), sizeof(meta_off));
            file.read(reinterpret_cast<char*>(&meta_size), sizeof(meta_size));
            if (file && meta_off != 0 && meta_size != 0) {
                char byte = 0;
                file.seekg(static_cast<std::streamoff>(meta_off));
                if (file.read(&byte, 1)) {
                    byte ^= 0x01;
                    file.seekp(static_cast<std::streamoff>(meta_off));
                    file.write(&byte, 1);
                    file.flush();
                    damaged = file.good();
                }
            }
        }
    }
    CHECK(damaged, "fixture damages on-disk MetaBlock after warming parsed metadata");
    if (damaged) {
        const lsm::Status status = reader->ValidateFullIntegrity();
        CHECK(status.IsCorruption() &&
              status.ToString().find("meta block CRC32C mismatch") != std::string::npos,
            "full integrity scan rereads and detects damaged MetaBlock despite warm parsed cache");
    }
}

// A CRC-valid MetaBlock rewrite after Open must not let VerifyIntegrity
// validate a different metadata view from the one used by normal reads.
static void TestFullIntegrityDetectsMetaCacheDivergence() {
    std::printf("=== SST full integrity detects CRC-valid Meta cache divergence ===\\n");
    TmpDir dir("lsm_integrity_meta_cache_divergence");
    lsm::Options opt;
    opt.db_path = dir.Str();
    std::string sst_path;
    {
        lsm::DB db(opt);
        CHECK(db.Put("a", "one").ok(), "Meta divergence fixture point value");
        CHECK(db.DeleteRange("b", "d").ok(), "Meta divergence fixture range tombstone");
        CHECK(db.Flush().ok(), "Meta divergence fixture flush");
    }
    for (const auto& entry : fs::directory_iterator(dir.p)) {
        if (entry.path().extension() == ".sst") {
            sst_path = entry.path().string();
            break;
        }
    }
    CHECK(!sst_path.empty(), "Meta divergence fixture SST exists");
    if (sst_path.empty()) return;

    auto reader = lsm::TableReader::Open(sst_path, nullptr);
    CHECK(static_cast<bool>(reader), "Meta divergence fixture reader opens");
    if (!reader) return;
    const auto* tombstones = reader->MetaRangeTombstones();
    CHECK(tombstones && tombstones->size() == 1,
        "normal read path caches the original range tombstone");
    if (!tombstones || tombstones->size() != 1) return;

    lsm::MetaBlockBuilder replacement;
    for (size_t i = 0; i < tombstones->size(); ++i) {
        auto tombstone = (*tombstones)[i];
        if (i == 0) {
            // Same encoded lengths, but a different valid half-open interval.
            tombstone.begin_key = "c";
            tombstone.end_key = "e";
        }
        replacement.AddRangeTombstone(tombstone);
    }
    if (const auto* operands = reader->MetaMergeOperands()) {
        for (const auto& operand : *operands)
            replacement.AddMergeOperand(operand);
    }
    const std::string replacement_payload = replacement.Finish();

    uint32_t meta_off = 0;
    uint32_t meta_size = 0;
    bool rewritten = false;
    {
        std::fstream file(sst_path, std::ios::in | std::ios::out | std::ios::binary);
        file.seekg(0, std::ios::end);
        const auto length = file.tellg();
        if (length >= std::streamoff(lsm::kFooterSize)) {
            file.seekg(length - std::streamoff(16) /* meta_off/meta_size 位于 52B footer 的 [36..43]，即尾前 16B */);
            file.read(reinterpret_cast<char*>(&meta_off), sizeof(meta_off));
            file.read(reinterpret_cast<char*>(&meta_size), sizeof(meta_size));
            if (file && meta_off != 0 && meta_size == replacement_payload.size()) {
                const uint32_t crc = lsm::CRC32C::Compute(
                    replacement_payload.data(), replacement_payload.size());
                char trailer[5] = {
                    static_cast<char>(lsm::CompressionType::kNone), 0, 0, 0, 0
                };
                for (int i = 0; i < 4; ++i)
                    trailer[i + 1] = static_cast<char>((crc >> (8 * i)) & 0xff);
                file.seekp(static_cast<std::streamoff>(meta_off));
                file.write(replacement_payload.data(),
                    static_cast<std::streamsize>(replacement_payload.size()));
                file.seekp(static_cast<std::streamoff>(
                    static_cast<uint64_t>(meta_off) + meta_size));
                file.write(trailer, sizeof(trailer));
                file.flush();
                rewritten = file.good();
            }
        }
    }
    if (!rewritten) {
        std::printf("  [Meta fixture] off=%u size=%u replacement=%zu\n",
            meta_off, meta_size, replacement_payload.size());
    }
    CHECK(rewritten, "fixture replaces Meta payload and recomputes a valid CRC32C");
    if (rewritten) {
        const lsm::Status status = reader->ValidateFullIntegrity();
        CHECK(status.IsCorruption() &&
              status.ToString().find("SST Meta bytes changed since open") != std::string::npos,
            "full scan detects CRC-valid disk Meta differing from cached read view");
    }
}

// Footer bytes are parsed and cached at Open. The offline verifier must reread
// the current footer instead of trusting cached offsets/magic after external damage.
static void TestFullIntegrityBypassesFooterCache() {
    std::printf("=== SST full integrity bypasses Footer cache ===\\n");
    TmpDir dir("lsm_integrity_bypass_footer_cache");
    lsm::Options opt;
    opt.use_bloom = true;
    const fs::path path = dir.p / "903.sst";
    {
        lsm::TableBuilder builder(path.string(), opt);
        const std::string ikey = lsm::MakeInternalKey(
            "footer-key", 9, lsm::ValueType::kValue);
        builder.Add(lsm::Slice(ikey), lsm::Slice("value"));
        CHECK(builder.Finish().ok(), "Footer cache fixture SST built");
    }

    auto reader = lsm::TableReader::Open(path.string(), nullptr);
    CHECK(static_cast<bool>(reader), "Footer cache fixture reader opens");
    if (!reader) return;
    const uint64_t size = fs::file_size(path);
    const bool damaged = size >= lsm::kFooterSize &&
        FlipByte(path.string(), size - lsm::kFooterSize + 32); // Footer magic
    CHECK(damaged, "fixture flips the on-disk Footer magic after TableReader::Open");
    if (damaged) {
        const lsm::Status status = reader->ValidateFullIntegrity();
        CHECK(status.IsCorruption() &&
              status.ToString().find("footer changed since open") != std::string::npos,
            "full integrity scan rereads Footer and rejects changed magic");
    }
}

// The index has no checksum and is cached by TableReader::Open. Full
// verification must compare its current on-disk bytes with the parsed entries.
static void TestFullIntegrityBypassesIndexCache() {
    std::printf("=== SST full integrity rereads the Index block ===\\n");
    TmpDir dir("lsm_integrity_bypass_index_cache");
    lsm::Options opt;
    const fs::path path = dir.p / "904.sst";
    {
        lsm::TableBuilder builder(path.string(), opt);
        const std::string ikey = lsm::MakeInternalKey(
            "index-key", 11, lsm::ValueType::kValue);
        builder.Add(lsm::Slice(ikey), lsm::Slice("value"));
        CHECK(builder.Finish().ok(), "Index cache fixture SST built");
    }

    auto reader = lsm::TableReader::Open(path.string(), nullptr);
    CHECK(static_cast<bool>(reader), "Index cache fixture reader opens");
    if (!reader) return;

    uint64_t index_off = 0;
    uint64_t index_size = 0;
    {
        std::ifstream file(path, std::ios::binary);
        file.seekg(0, std::ios::end);
        const auto length = file.tellg();
        if (length >= std::streamoff(lsm::kFooterSize)) {
            file.seekg(length - std::streamoff(lsm::kFooterSize));
            file.read(reinterpret_cast<char*>(&index_off), sizeof(index_off));
            file.read(reinterpret_cast<char*>(&index_size), sizeof(index_size));
        }
    }
    const bool damaged = index_size > 20 &&
        index_off <= fs::file_size(path) - 20 &&
        FlipByte(path.string(), index_off + 20); // First byte of cached separator key.
    CHECK(damaged, "fixture mutates on-disk Index after TableReader::Open");
    if (damaged) {
        const lsm::Status status = reader->ValidateFullIntegrity();
        CHECK(status.IsCorruption() &&
              status.ToString().find("SST index bytes changed since open") != std::string::npos,
            "full integrity scan rereads and detects Index damage despite cached entries");
    }
}

// A valid-looking Bloom bitmap with cleared bits can return false for a key
// that is physically present. Full verification must reread Bloom bytes and
// compare every actual data key against the filter.
static void TestFullIntegrityDetectsBloomFalseNegative() {
    std::printf("=== SST full integrity detects Bloom false negatives ===\n");
    TmpDir dir("lsm_integrity_bloom_false_negative");
    lsm::Options opt;
    opt.use_bloom = true;
    opt.filter_kind = lsm::FilterKind::kStandardBloom;
    const fs::path path = dir.p / "902.sst";
    {
        lsm::TableBuilder builder(path.string(), opt);
        const std::string ikey = lsm::MakeInternalKey(
            "bloom-key", 7, lsm::ValueType::kValue);
        builder.Add(lsm::Slice(ikey), lsm::Slice("value"));
        CHECK(builder.Finish().ok(), "Bloom false-negative fixture SST built");
    }

    auto reader = lsm::TableReader::Open(path.string(), nullptr);
    CHECK(static_cast<bool>(reader), "Bloom false-negative fixture reader opens");
    if (!reader) return;
    const auto before = reader->Get(lsm::Slice("bloom-key"));
    CHECK(before.status.ok() && before.found,
        "original Bloom filter permits lookup of its data key");

    uint64_t bloom_off = 0, bloom_size = 0;
    bool damaged = false;
    {
        std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
        file.seekg(0, std::ios::end);
        const auto length = file.tellg();
        if (length >= std::streamoff(lsm::kFooterSize)) {
            const auto footer = length - std::streamoff(lsm::kFooterSize);
            file.seekg(footer + std::streamoff(16));
            file.read(reinterpret_cast<char*>(&bloom_off), sizeof(bloom_off));
            file.read(reinterpret_cast<char*>(&bloom_size), sizeof(bloom_size));
            if (file && bloom_size > 1) {
                // Preserve the final k byte; clear every bit in the Bloom bitmap.
                std::string zeros(static_cast<size_t>(bloom_size - 1), '\0');
                file.seekp(static_cast<std::streamoff>(bloom_off));
                file.write(zeros.data(), static_cast<std::streamsize>(zeros.size()));
                file.flush();
                damaged = file.good();
            }
        }
    }
    CHECK(damaged, "fixture clears Bloom bits after TableReader has opened the SST");
    if (damaged) {
        const lsm::Status status = reader->ValidateFullIntegrity();
        CHECK(status.IsCorruption() &&
              status.ToString().find("Bloom filter has a false negative") != std::string::npos,
            "full scan rereads Bloom bytes and rejects a false-negative filter");
    }
}

// Exercise the same full-SST verifier through the public DB API, including
// the read-only open path used by offline tooling.
static void TestDbVerifyIntegrityApi() {
    std::printf("=== DB full integrity API ===\n");
    TmpDir dir("lsm_db_verify_integrity_api");
    lsm::Options opt;
    opt.db_path = dir.p.generic_string();
    opt.bg_interval_ms = 50;

    {
        lsm::DB db(opt);
        CHECK(db.Put("a", "one").ok(), "integrity API seed key a");
        CHECK(db.Put("c", "three").ok(), "integrity API seed key c");
        CHECK(db.Put("e", "five").ok(), "integrity API seed key e");
        CHECK(db.DeleteRange("b", "d").ok(), "integrity API range tombstone");
        CHECK(db.Flush().ok(), "integrity API flush data and metadata");

        lsm::IntegrityReport report;
        const lsm::Status status = db.VerifyIntegrity(&report);
        CHECK(status.ok(), "writable DB full integrity scan succeeds");
        CHECK(report.sst_files_checked > 0 && report.data_blocks_checked > 0 &&
              report.meta_sst_files > 0,
            "integrity report counts data blocks and Meta-bearing SSTs");

        auto read_only = lsm::DB::OpenReadOnly(opt);
        lsm::IntegrityReport read_only_report;
        const lsm::Status read_only_status =
            read_only->VerifyIntegrity(&read_only_report);
        CHECK(read_only_status.ok(), "read-only DB full integrity scan succeeds");
        CHECK(read_only_report.sst_files_checked == report.sst_files_checked &&
              read_only_report.data_blocks_checked == report.data_blocks_checked,
            "read-only and writable snapshots verify the same live SST set");
    }
}

// ---------------- 补充: 旧版无 trailer Meta SST 向后兼容 ----------------
static void TestLegacyMetaWithoutTrailerCompatibility() {
    std::printf("=== Legacy SST Meta without CRC trailer compatibility ===\n");
    TmpDir dir("lsm_integrity_legacy_meta");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100000;
    {
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        CHECK(db.Put("legacy-key", "base").ok(), "legacy meta fixture base Put");
        CHECK(db.Merge("legacy-key", "-operand").ok(), "legacy meta fixture Merge");
        CHECK(db.Flush().ok(), "legacy meta fixture Flush");
    }

    bool converted = false;
    for (const auto& entry : fs::directory_iterator(dir.p)) {
        if (entry.path().extension() != ".sst") continue;
        const std::string path = entry.path().string();
        std::ifstream in(path, std::ios::binary);
        if (!in) continue;
        std::string bytes((std::istreambuf_iterator<char>(in)),
            std::istreambuf_iterator<char>());
        in.close();
        if (bytes.size() < lsm::kFooterSize) continue;

        // Footer: index_off/index_size/bloom_off/bloom_size + magic + meta_off/meta_size.
        const size_t footer = bytes.size() - lsm::kFooterSize;
        uint64_t index_off = 0, bloom_off = 0;
        uint32_t meta_off = 0, meta_size = 0;
        std::memcpy(&index_off, bytes.data() + footer, sizeof(index_off));
        std::memcpy(&bloom_off, bytes.data() + footer + 16, sizeof(bloom_off));
        std::memcpy(&meta_off, bytes.data() + footer + 36, sizeof(meta_off));
        std::memcpy(&meta_size, bytes.data() + footer + 40, sizeof(meta_size));
        if (meta_off == 0 || meta_size == 0) continue;

        const uint64_t meta_end = static_cast<uint64_t>(meta_off) + meta_size;
        if (meta_end + 5 != bloom_off || meta_end + 5 > footer) continue;
        // New format trailer is exactly 5 bytes: compression type 0 + CRC32C.
        if (static_cast<uint8_t>(bytes[static_cast<size_t>(meta_end)]) != 0) continue;

        // Recreate the legacy layout: remove the trailer and shift Bloom/Index
        // left by five bytes. Keep the physical SST size unchanged by retaining
        // five padding bytes immediately before the footer; this avoids changing
        // the MANIFEST's authoritative file_size while preserving a valid EOF footer.
        bytes.erase(static_cast<size_t>(meta_end), 5);
        if (index_off < 5 || bloom_off < 5 || bytes.size() < lsm::kFooterSize) continue;
        index_off -= 5;
        bloom_off -= 5;
        bytes.insert(bytes.size() - lsm::kFooterSize, 5, '\0');
        const size_t new_footer = bytes.size() - lsm::kFooterSize;
        std::memcpy(bytes.data() + new_footer, &index_off, sizeof(index_off));
        std::memcpy(bytes.data() + new_footer + 16, &bloom_off, sizeof(bloom_off));

        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        if (!out) continue;
        out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
        out.close();
        if (out.good()) converted = true;
    }
    CHECK(converted, "fixture converted to legacy Meta payload without trailer");

    {
        lsm::DB reopened(opt);
        reopened.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        std::string value;
        const lsm::Status status = reopened.Get("legacy-key", &value);
        CHECK(status.ok() && value == "base-operand",
            "legacy Meta SST without CRC trailer remains readable");
    }
}

// ---------------- 跨配置差分（metamorphic 思想） ----------------
// 同一固定种子随机序列跑多个配置，全量校验结果必须一致。
static void RunConfigDiffOne(lsm::Options opt, Model& m, const char* label) {
    lsm::DB db(opt);
    db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
    std::mt19937 rng(20261211);
    for (int i = 0; i < 1500; ++i) {
        const std::string k = "x" + std::to_string(rng() % 300);
        const std::string v(1 + rng() % 16, static_cast<char>('a' + rng() % 26));
        const int op = static_cast<int>(rng() % 100);
        if (op < 40) {
            const auto st = db.Put(k, v);
            if (st.ok()) m.Put(k, v); else { ++g_fail; std::printf("  [diff] Put failed: %s\n", st.ToString().c_str()); }
        }
        else if (op < 52) {
            const auto st = db.Delete(k);
            if (st.ok()) m.Delete(k); else { ++g_fail; std::printf("  [diff] Delete failed: %s\n", st.ToString().c_str()); }
        }
        else if (op < 60) {
            const std::string k2 = "x" + std::to_string(rng() % 300);
            if (k != k2) {
                const std::string b = k < k2 ? k : k2, e = k < k2 ? k2 : k;
                const auto st = db.DeleteRange(b, e);
                if (st.ok()) m.DeleteRange(b, e); else { ++g_fail; std::printf("  [diff] DeleteRange failed: %s\n", st.ToString().c_str()); }
            }
        }
        else if (op < 70) {
            const auto st = db.Merge(k, v);
            if (st.ok()) m.Merge(k, v); else { ++g_fail; std::printf("  [diff] Merge failed: %s\n", st.ToString().c_str()); }
        }
        else {
            std::string got;
            lsm::Status s = db.Get(k, &got);
            auto mit = m.kv.find(k);
            if (mit == m.kv.end()) { if (!s.IsNotFound()) ++g_fail; }
            else if (!s.ok() || got != mit->second) ++g_fail;
        }
        if (i % 200 == 199) {
            const auto flush = db.Flush();
            if (!flush.ok()) { ++g_fail; std::printf("  [diff] Flush failed: %s\n", flush.ToString().c_str()); }
            if (i % 400 == 399) {
                const auto compact = db.Compact();
                if (!compact.ok()) { ++g_fail; std::printf("  [diff] Compact failed: %s\n", compact.ToString().c_str()); }
            }
        }
    }
    const int bad = VerifyAll(db, m, label);
    CHECK(bad == 0, std::string("跨配置差分 [") + label + "] 全量一致");
}

static void TestConfigDifferential() {
    std::printf("=== 跨配置差分（同序列 × 多配置） ===\n");
    // 共享模型：所有配置跑同一序列 → 终态必须一致（每个配置对模型单独校验）。
    {
        TmpDir dir("lsm_integrity_diff");
        const std::vector<std::pair<std::string, std::function<void(lsm::Options*)>>> cfgs = {
            { "default", [](lsm::Options* o) {} },
            { "cv-path", [](lsm::Options* o) { o->wal_cas = false; } },
            { "mmap",    [](lsm::Options* o) { o->use_mmap_reads = true; } },
            { "pread",   [](lsm::Options* o) { o->use_mmap_reads = false; } },
        };
        Model shared;
        for (const auto& [label, mutate] : cfgs) {
            lsm::Options opt;
            opt.db_path = (dir.p / label).string();
            opt.memtable_entries = 300;
            opt.level0_trigger = 2;
            mutate(&opt);
            Model m = shared;   // 从共享模型出发：序列相同 → 各配置终态须与模型一致
            RunConfigDiffOne(opt, m, label.c_str());
        }
        // 各配置的独立模型都从 shared 出发并施加同一序列 → 校验即差分。
    }
}

// ---------------- 多轮重启循环（WiredTiger 思想） ----------------
// 「写 → 关闭 → 重开 → 全量校验」多轮——单轮重启抓不到的 bug 需要多轮。
static void TestMultiRestart() {
    std::printf("=== 多轮重启循环 ===\n");
    TmpDir dir("lsm_integrity_restart");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 200;
    opt.level0_trigger = 2;
    Model m;
    std::mt19937 rng(4242);
    for (int round = 0; round < 3; ++round) {
        {
            lsm::DB db(opt);
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            for (int i = 0; i < 1200; ++i) {
                const std::string k = "r" + std::to_string(rng() % 250);
                const std::string v(1 + rng() % 10, static_cast<char>('a' + rng() % 26));
                const int op = static_cast<int>(rng() % 100);
                if (op < 45) {
                    const auto st = db.Put(k, v);
                    if (st.ok()) m.Put(k, v); else { ++g_fail; std::printf("  [restart] Put failed: %s\n", st.ToString().c_str()); }
                }
                else if (op < 60) {
                    const auto st = db.Delete(k);
                    if (st.ok()) m.Delete(k); else { ++g_fail; std::printf("  [restart] Delete failed: %s\n", st.ToString().c_str()); }
                }
                else if (op < 70) {
                    const auto st = db.Merge(k, v);
                    if (st.ok()) m.Merge(k, v); else { ++g_fail; std::printf("  [restart] Merge failed: %s\n", st.ToString().c_str()); }
                }
                else if (op < 75) {
                    const std::string k2 = "r" + std::to_string(rng() % 250);
                    if (k != k2) {
                        const std::string b = k < k2 ? k : k2, e = k < k2 ? k2 : k;
                        const auto st = db.DeleteRange(b, e);
                        if (st.ok()) m.DeleteRange(b, e); else { ++g_fail; std::printf("  [restart] DeleteRange failed: %s\n", st.ToString().c_str()); }
                    }
                } else {
                    std::string got;
                    lsm::Status s = db.Get(k, &got);
                    auto mit = m.kv.find(k);
                    if (mit == m.kv.end()) { if (!s.IsNotFound()) ++g_fail; }
                    else if (!s.ok() || got != mit->second) ++g_fail;
                }
            }
            const auto flush = db.Flush();
            if (!flush.ok()) { ++g_fail; std::printf("  [restart] Flush failed: %s\n", flush.ToString().c_str()); }
        }   // 关闭
        {
            lsm::DB db2(opt);
            db2.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            const int bad = VerifyAll(db2, m, ("重启轮" + std::to_string(round)).c_str());
            CHECK(bad == 0, ("多轮重启 第 " + std::to_string(round) + " 轮全量一致").c_str());
        }
    }
}

// ---------------- WAL crash/reopen 与独立逻辑模型交叉验证 ----------------
static bool ApplyCrashRecoveryWorkload(lsm::DB& db) {
    if (!db.Put("crash-a", "base").ok()) return false;
    if (!db.Merge("crash-a", "-m1").ok()) return false;
    if (!db.Put("crash-b", "old").ok()) return false;

    lsm::WriteBatch batch;
    batch.Put("crash-b", "new");
    batch.entries.push_back({ lsm::RecordType::kMerge, "crash-a", "-batch" });
    batch.Delete("crash-c");
    if (!db.Write(batch).ok()) return false;

    if (!db.Put("crash-r10", "before").ok()) return false;
    if (!db.Put("crash-r50", "deleted").ok()) return false;
    if (!db.DeleteRange("crash-r00", "crash-r99").ok()) return false;
    if (!db.Put("crash-r50", "after").ok()) return false;
    if (!db.Merge("crash-r50", "-range").ok()) return false;
    if (!db.Merge("crash-only", "orphan").ok()) return false;
    if (!db.Put("", "empty-value").ok()) return false;
    return true;
}

static int RunCrashRecoveryChild(const std::string& path) {
    lsm::Options opt;
    opt.db_path = path;
    opt.sync_wal = true;                 // 每个已确认操作都必须有强持久化边界。
    opt.wal_sync_interval_us = 0;
    opt.memtable_entries = 100000;       // 确保本 workload 留在 WAL/MemTable。
    opt.memtable_bytes = 64ull * 1024 * 1024;
    opt.level0_trigger = 100;
    opt.bg_interval_ms = 60000;          // 避免后台周期在子进程退出前触发 Flush。
    lsm::DB db(opt);
    db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
    if (!ApplyCrashRecoveryWorkload(db)) return 3;

    // Deliberately bypass DB::~DB: the parent must recover the acknowledged
    // WAL prefix into a fresh MemTable instead of observing a final Flush.
    std::_Exit(0);
}

static int RunCrashRecoverySubprocess(const fs::path& executable,
    const fs::path& database_path) {
#ifdef _WIN32
    // Avoid cmd.exe quoting rules for drive letters and backslashes.
    return static_cast<int>(_wspawnl(_P_WAIT,
        executable.c_str(), executable.c_str(), L"--crash-child",
        database_path.c_str(), static_cast<const wchar_t*>(nullptr)));
#else
    const pid_t child = ::fork();
    if (child < 0) return -1;
    if (child == 0) {
        ::execl(executable.c_str(), executable.c_str(),
            "--crash-child", database_path.c_str(), static_cast<char*>(nullptr));
        ::_exit(127);
    }
    int status = 0;
    if (::waitpid(child, &status, 0) != child) return -1;
    if (WIFEXITED(status)) return WEXITSTATUS(status);
    return WIFSIGNALED(status) ? 128 + WTERMSIG(status) : -1;
#endif
}

static void TestProcessCrashRecoveryAgainstModel() {
    std::printf("=== Process crash: WAL replay vs independent logical model ===\n");
    TmpDir dir("lsm_integrity_process_crash_recovery");
    CHECK(!g_executable_path.empty(), "crash recovery test knows its executable path");
    if (g_executable_path.empty()) return;

    const fs::path executable = fs::absolute(fs::path(g_executable_path));
    const int child_status = RunCrashRecoverySubprocess(executable, dir.p);
    CHECK(child_status == 0, "child exits without running DB destructor after durable WAL writes");
    if (child_status != 0) return;

    bool has_sst = false;
    for (const auto& entry : fs::directory_iterator(dir.p))
        if (entry.path().extension() == ".sst") has_sst = true;
    CHECK(!has_sst, "crash fixture contains no SST: recovery must replay WAL into MemTable");

    Model expected;
    expected.Put("crash-a", "base");
    expected.Merge("crash-a", "-m1");
    expected.Put("crash-b", "old");
    expected.Put("crash-b", "new");
    expected.Merge("crash-a", "-batch");
    expected.Delete("crash-c");
    expected.Put("crash-r10", "before");
    expected.Put("crash-r50", "deleted");
    expected.DeleteRange("crash-r00", "crash-r99");
    expected.Put("crash-r50", "after");
    expected.Merge("crash-r50", "-range");
    expected.Merge("crash-only", "orphan");
    expected.Put("", "empty-value");

    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.sync_wal = true;
    opt.wal_sync_interval_us = 0;
    opt.memtable_entries = 100000;
    opt.memtable_bytes = 64ull * 1024 * 1024;
    opt.level0_trigger = 100;
    opt.bg_interval_ms = 60000;
    lsm::DB reopened(opt);
    reopened.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
    const int bad = VerifyAll(reopened, expected, "process-crash WAL replay");
    CHECK(bad == 0,
        "all acknowledged Put/Delete/WriteBatch/Merge/DeleteRange records match the model after process crash");
}

// ---------------- 补充 1: 快照与 DeleteRange/Merge 组合（MVCC 旧值完整性） ----------------
// 快照读必须返回「创建时点」的旧值，后续 Put/Delete/DeleteRange/Merge 不得
// 影响已创建快照的读。
static void TestSnapshotCombo() {
    std::printf("=== 补充: 快照与 DeleteRange/Merge 组合 ===\n");
    TmpDir dir("lsm_integrity_snap");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 200;
    lsm::DB db(opt);
    db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
    CHECK(db.Put("sk", "base").ok(), "快照组合: 建立 base");
    CHECK(db.Merge("sk", "op1").ok(), "快照组合: 建立 op1");
    auto snap = db.GetSnapshot();          // 快照：baseop1
    // 快照后各种操作。
    CHECK(db.Merge("sk", "op2").ok(), "快照组合: Merge op2");
    CHECK(db.Put("sk", "overwrite").ok(), "快照组合: 覆盖 sk");
    CHECK(db.Delete("sk2").ok(), "快照组合: Delete sk2");
    CHECK(db.Put("sk2", "v2").ok(), "快照组合: 重写 sk2");
    CHECK(db.DeleteRange("sr0", "sr9").ok(), "快照组合: DeleteRange");
    CHECK(db.Put("sr5", "v5").ok(), "快照组合: DeleteRange 后重写");
    // Flush/Compaction 也必须保留快照时点需要的 base 和 Merge operand。
    CHECK(db.Flush().ok(), "补充: 快照期间 Flush");
    CHECK(db.Compact().ok(), "补充: 快照期间 Compaction");
    std::string v;
    lsm::Status s = db.Get("sk", &v, snap.get());
    CHECK(s.ok() && v == "baseop1",
        "补充: 快照读 Merge 键 = 创建时点值 baseop1");
    // 当前读：覆盖后 overwrite。
    s = db.Get("sk", &v);
    CHECK(s.ok() && v == "overwrite", "补充: 当前读 = overwrite（快照不影响当前）");
    // 快照读 DeleteRange 之后的键：快照创建时 sr5 不存在（DeleteRange 之后 Put 的）
    // ——快照创建前 sr5 不存在 → 快照读 NotFound。
    std::string v5;
    s = db.Get("sr5", &v5, snap.get());
    CHECK(s.IsNotFound(), "补充: 快照读创建时不存在的键 NotFound");
    // 当前读 sr5 = v5（DeleteRange 后 Put 可见）。
    s = db.Get("sr5", &v5);
    CHECK(s.ok() && v5 == "v5", "补充: 当前读 DeleteRange 后 Put 可见");
}

// ---------------- 补充 2: 特殊值（大值/空值/二进制 key） ----------------
static void TestSpecialValues() {
    std::printf("=== 补充: 大值/空值/二进制 key ===\n");
    TmpDir dir("lsm_integrity_special");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 50;
    opt.level0_trigger = 2;
    Model m;
    {
        lsm::DB db(opt);
        // 大值（跨多块）。
        const std::string big(3 * 4096, 'B');
        const lsm::Status big_status = db.Put("big", big);
        CHECK(big_status.ok(), "特殊值: 大 value Put");
        if (big_status.ok()) m.Put("big", big);
        // 空值。
        const lsm::Status empty_status = db.Put("empty", "");
        CHECK(empty_status.ok(), "特殊值: 空 value Put");
        if (empty_status.ok()) m.Put("empty", "");
        // 二进制 key（含 '\0' 和 0xFF）。
        const std::string binkey("bin\0key\xFF", 9);
        const lsm::Status binary_status = db.Put(binkey, "bv");
        CHECK(binary_status.ok(), "特殊值: 二进制 key Put");
        if (binary_status.ok()) m.Put(binkey, "bv");
        CHECK(db.Flush().ok(), "特殊值: Flush");
        CHECK(db.Compact().ok(), "特殊值: Compact");
    }
    {
        lsm::DB db2(opt);
        const int bad = VerifyAll(db2, m, "补充特殊值");
        CHECK(bad == 0, "补充: 大值/空值/二进制 key round-trip 一致");
    }
}

// ---------------- 补充 3: 单 key 万次覆盖链 ----------------
static void TestSingleKeyChain() {
    std::printf("=== 补充: 单 key 万次覆盖链 ===\n");
    TmpDir dir("lsm_integrity_chain");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 300;
    opt.level0_trigger = 2;
    Model m;
    std::mt19937 rng(999);
    {
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        for (int i = 0; i < 10000; ++i) {
            const int op = static_cast<int>(rng() % 100);
            const std::string v(1 + rng() % 5, static_cast<char>('a' + rng() % 26));
            if (op < 40) {
                const auto st = db.Put("chain", v);
                if (st.ok()) m.Put("chain", v); else { ++g_fail; std::printf("  [chain] Put failed: %s\n", st.ToString().c_str()); }
            }
            else if (op < 55) {
                const auto st = db.Delete("chain");
                if (st.ok()) m.Delete("chain"); else { ++g_fail; std::printf("  [chain] Delete failed: %s\n", st.ToString().c_str()); }
            }
            else {
                const auto st = db.Merge("chain", v);
                if (st.ok()) m.Merge("chain", v); else { ++g_fail; std::printf("  [chain] Merge failed: %s\n", st.ToString().c_str()); }
            }
            if (i % 500 == 499) {
                const auto flush = db.Flush();
                const auto compact = flush.ok() ? db.Compact() : flush;
                if (!flush.ok() || !compact.ok()) {
                    ++g_fail;
                    std::printf("  [chain] Flush/Compact failed: %s / %s\n",
                        flush.ToString().c_str(), compact.ToString().c_str());
                }
            }
        }
    }
    {
        lsm::DB db2(opt);
        db2.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        // 单 key：直接 Get 对比；纯 Merge 键的迭代器覆盖由 VerifyAll / failure test 验证。
        std::string got;
        lsm::Status s = db2.Get("chain", &got);
        auto mit = m.kv.find("chain");
        if (mit == m.kv.end()) {
            CHECK(s.IsNotFound(), "补充: 单 key 万次覆盖链终态 NotFound");
        } else {
            CHECK(s.ok() && got == mit->second, "补充: 单 key 万次覆盖链终态完整值一致");
        }
    }
}

// ---------------- 专项: MergeOperator FullMerge 错误必须传播 ----------------
struct FailingMergeOperator : lsm::MergeOperator {
    bool FullMerge(const MergeInput&, std::string*) const override { return false; }
    const char* Name() const override { return "FailingMergeOperator"; }
};

static void TestMergeOperatorFailurePropagation() {
    std::printf("=== MergeOperator FullMerge failure propagation ===\n");
    TmpDir dir("lsm_integrity_merge_failure");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100000;
    lsm::DB db(opt);
    db.SetMergeOperator(std::make_shared<FailingMergeOperator>());

    CHECK(db.Put("with-base", "base").ok(), "failing MergeOperator base Put");
    CHECK(db.Merge("with-base", "operand").ok(), "failing MergeOperator with-base Merge");
    CHECK(db.Merge("without-base", "operand").ok(), "failing MergeOperator without-base Merge");
    CHECK(db.Flush().ok(), "failing MergeOperator meta Flush");

    std::string value;
    const lsm::Status with_base = db.Get("with-base", &value);
    CHECK(with_base.code() == lsm::Code::kIOError,
        "Get propagates FullMerge failure instead of returning the base value");
    const lsm::Status without_base = db.Get("without-base", &value);
    CHECK(without_base.code() == lsm::Code::kIOError,
        "Get propagates FullMerge failure instead of returning NotFound");

    const auto batch = db.MultiGet({"with-base", "without-base"});
    CHECK(batch.size() == 2 &&
        batch[0].first.code() == lsm::Code::kIOError &&
        batch[1].first.code() == lsm::Code::kIOError,
        "MultiGet preserves FullMerge IOError for every failing key");

    auto it = db.NewIterator();
    it->Seek(lsm::Slice("with-base", sizeof("with-base") - 1));
    CHECK(!it->status().ok() && it->status().code() == lsm::Code::kIOError,
        "DBIterator propagates FullMerge failure for a key with a base");

    // Use a separate database containing only a pure Merge key: DBIterator
    // seeks to the first key in its constructor, so this guarantees the very
    // first FullMerge call is the meta-only branch (no earlier base-key failure).
    TmpDir pure_dir("lsm_integrity_merge_failure_iterator");
    lsm::Options pure_opt;
    pure_opt.db_path = pure_dir.Str();
    lsm::DB pure_db(pure_opt);
    pure_db.SetMergeOperator(std::make_shared<FailingMergeOperator>());
    CHECK(pure_db.Merge("pure-key", "operand").ok(), "pure Merge iterator fixture");
    CHECK(pure_db.Flush().ok(), "pure Merge iterator fixture Flush");
    auto pure_merge_it = pure_db.NewIterator();
    CHECK(!pure_merge_it->status().ok() &&
        pure_merge_it->status().code() == lsm::Code::kIOError,
        "DBIterator propagates FullMerge failure for a meta-only Merge key");
}

// ---------------- 专项: DBIterator owns the MergeOperator it captured ----------------
struct TaggedMergeOperator : lsm::MergeOperator {
    explicit TaggedMergeOperator(std::string tag) : tag_(std::move(tag)) {}
    bool FullMerge(const MergeInput& in, std::string* out) const override {
        if (in.has_base) *out = in.base_value;
        else out->clear();
        out->append(tag_);
        for (const auto& operand : in.operands) out->append(operand);
        return true;
    }
    const char* Name() const override { return "TaggedMergeOperator"; }
    std::string tag_;
};

static void TestIteratorOwnsMergeOperator() {
    std::printf("=== DBIterator retains captured MergeOperator lifetime ===\n");
    TmpDir dir("lsm_integrity_iterator_merge_operator_lifetime");
    lsm::Options opt;
    opt.db_path = dir.Str();
    opt.memtable_entries = 100000;
    {
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        CHECK(db.Merge("a", "1").ok(), "iterator operator fixture key a");
        CHECK(db.Merge("b", "2").ok(), "iterator operator fixture key b");
        CHECK(db.Flush().ok(), "iterator operator fixture Flush");
    }
    {
        lsm::DB db(opt);
        auto captured = std::make_shared<TaggedMergeOperator>("captured:");
        std::weak_ptr<const TaggedMergeOperator> captured_weak = captured;
        db.SetMergeOperator(captured);
        auto it = db.NewIterator();
        CHECK(it && it->Valid() && it->Key() == lsm::Slice("a") &&
              it->Value() == lsm::Slice("captured:1"),
            "iterator initially resolves first key with captured operator");

        // Reconfiguration is permitted before this DB instance performs a Merge.
        // The iterator must retain the exact operator object used at construction,
        // rather than keeping a raw pointer into DB::Impl::merge_op_.
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        captured.reset();
        CHECK(!captured_weak.expired(),
            "iterator keeps its captured MergeOperator alive after DB replacement");
        if (!captured_weak.expired()) {
            it->Next();
            CHECK(it->Valid() && it->Key() == lsm::Slice("b") &&
                  it->Value() == lsm::Slice("captured:2"),
                "iterator continues using its captured operator for later keys");
        }
        it.reset();
        CHECK(captured_weak.expired(),
            "captured MergeOperator is released after iterator destruction");
    }
}

// 执行期验证必须同时给出成功路径和“损坏不能被记成通过”的路径。
// kFull 不声称外部参考模型、obsolete WAL 或独立 MemTable 已被证明。
static void TestRuntimeIntegrityModes() {
    std::printf("=== runtime integrity modes ===\n");
    const uint32_t full_bits = static_cast<uint32_t>(lsm::IntegrityMode::kFull);
    {
        TmpDir dir("lsm_runtime_integrity_positive");
        lsm::Options opt;
        opt.db_path = dir.Str();
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        lsm::WriteOptions synced;
        synced.sync = true;
        CHECK(db.Put("a", "A", synced).ok(), "runtime integrity durable put");
        CHECK(db.Merge("a", "+B", synced).ok(), "runtime integrity durable merge");
        CHECK(db.Put("c", "C", synced).ok(), "runtime integrity deleted key");
        CHECK(db.Delete("c", synced).ok(), "runtime integrity point delete");
        CHECK(db.Put("e", "E", synced).ok(), "runtime integrity ranged key");
        CHECK(db.DeleteRange("d", "f", synced).ok(), "runtime integrity delete range");
        CHECK(db.Put("z", "Z", synced).ok(), "runtime integrity survivor");

        lsm::IntegrityReport recovery;
        const lsm::Status recovery_status =
            db.VerifyIntegrity(lsm::IntegrityMode::kRecovery, &recovery);
        CHECK(recovery_status.ok(),
            "synced WAL recovery dependencies verify: " + recovery_status.ToString());
        CHECK(recovery_status.ok() && recovery.wal_segments_checked >= 1 &&
              recovery.wal_durable_records >= 1,
            "recovery mode parses at least one durable WAL record");
        CHECK(!recovery.external_reference_model_checked &&
              !recovery.memtable_isolated_checked &&
              !recovery.obsolete_wal_checked,
            "recovery mode does not claim unchecked oracles");

        lsm::IntegrityReport mem_only;
        const lsm::Status mem_status =
            db.VerifyIntegrity(lsm::IntegrityMode::kReadPath, &mem_only);
        CHECK(mem_status.ok() && mem_only.keys_crosschecked == 2,
            "read-path mode cross-checks the two visible memtable keys");

        CHECK(db.Flush().ok(), "runtime integrity flush");
        lsm::IntegrityReport full;
        const lsm::Status full_status = db.VerifyIntegrity(lsm::IntegrityMode::kFull, &full);
        CHECK(full_status.ok() && full.modes_completed == full_bits &&
              full.sst_files_checked > 0 && full.keys_crosschecked == 2,
            "full mode completes SST, recovery and read-path checks together: " +
                full_status.ToString());
        std::string visible;
        CHECK(db.Get("a", &visible).ok() && visible == "A+B",
            "full mode leaves the merge result readable");
        CHECK(db.Get("e", &visible).IsNotFound() && db.Get("c", &visible).IsNotFound(),
            "full mode leaves point and range deletes in effect");
    }
    {
        TmpDir dir("lsm_runtime_integrity_damage");
        lsm::Options opt;
        opt.db_path = dir.Str();
        {
            lsm::DB db(opt);
            lsm::WriteOptions synced;
            synced.sync = true;
            CHECK(db.Put("k", "v", synced).ok(), "damage fixture durable put");
            CHECK(db.Flush().ok(), "damage fixture flush");
        }
        auto db = lsm::DB::OpenReadOnly(opt);
        lsm::IntegrityReport sst;
        CHECK(db->VerifyIntegrity(&sst).ok() && sst.sst_files_checked > 0,
            "SST-only verification still passes before WAL damage");

        bool removed_wal = false;
        for (const auto& entry : fs::directory_iterator(dir.p)) {
            const std::string name = entry.path().filename().string();
            if (name.rfind("WAL-", 0) == 0 && name.size() >= 8 &&
                name.compare(name.size() - 4, 4, ".log") == 0) {
                fs::remove(entry.path());
                removed_wal = true;
            }
        }
        CHECK(removed_wal, "damage fixture removed at least one published WAL segment");
        lsm::IntegrityReport broken;
        const lsm::Status broken_status =
            db->VerifyIntegrity(lsm::IntegrityMode::kRecovery, &broken);
        CHECK(broken_status.IsCorruption() &&
              broken_status.ToString().find("missing a published segment") != std::string::npos,
            "recovery mode rejects a missing published WAL segment");
        CHECK(db->VerifyIntegrity(&sst).ok(),
            "SST-only mode does not pretend to have checked the missing WAL");

        {
            std::ofstream current(dir.p / "CURRENT", std::ios::binary | std::ios::trunc);
            current << "MANIFEST-999999";
        }
        const lsm::Status current_status =
            db->VerifyIntegrity(lsm::IntegrityMode::kRecovery, &broken);
        CHECK(current_status.IsCorruption() &&
              current_status.ToString().find("CURRENT does not name the pinned MANIFEST") !=
                  std::string::npos,
            "recovery mode rejects a CURRENT pointer that no longer names the pinned MANIFEST");
    }
}

// SST-D1: 恢复依赖扫描期间 MANIFEST 锚点发生并发提交（WAL durable boundary
// 推进），即使全部文件检查通过，也不得把基于过期锚点的结论记为通过——必须
// 返回 IOError（扫描被打断）。注入手法：装饰 GetChildren（恢复扫描在锚点
// 捕获之后调用），在扫描中途经同一 DB 提交一条真实的同步写（sync=true 的
// durable boundary 回调会推进锚点），确定性改变锚点；不依赖线程调度时序，
// 也不引入第二个 VersionSet 实例的陈旧写偏移。
static void TestRecoveryVerifyAnchorChangeDuringScan() {
    std::printf("=== recovery verify anchor change during scan ===\n");
    TmpDir dir("lsm_recovery_verify_anchor_change");
    lsm::Options opt;
    opt.db_path = dir.Str();
    struct AnchorMutatingFs : public test::FaultInjectingFileSystem {
        std::string db_path;
        lsm::DB* db = nullptr;
        bool mutate_once = false;
        bool mutated = false;
        bool commit_ok = false;
        AnchorMutatingFs(lsm::FileSystem* base)
            : test::FaultInjectingFileSystem(base, std::make_shared<test::FaultPlan>()) {}
        lsm::Status GetChildren(const std::string& d,
            std::vector<std::string>* result) override {
            if (mutate_once && !mutated && d == db_path && db != nullptr) {
                mutated = true;  // 先置位：写入路径若再枚举目录不会递归注入。
                // 真实并发提交：同步写的 durable boundary 回调推进锚点。
                lsm::WriteOptions synced;
                synced.sync = true;
                commit_ok = db->Put("concurrent-key", "concurrent-value", synced).ok();
            }
            return test::FaultInjectingFileSystem::GetChildren(d, result);
        }
    };
    auto injected = std::make_unique<AnchorMutatingFs>(lsm::FileSystem::Default());
    injected->db_path = dir.Str();
    test::ScopedFileSystemOverride override_fs(injected.get());
    {
        lsm::DB db(opt);
        injected->db = &db;
        lsm::WriteOptions synced;
        synced.sync = true;
        CHECK(db.Put("anchor-key", "anchor-value", synced).ok(),
            "anchor-change fixture durable put");

        // 基线：无并发提交时恢复模式通过。
        lsm::IntegrityReport baseline;
        const lsm::Status baseline_status =
            db.VerifyIntegrity(lsm::IntegrityMode::kRecovery, &baseline);
        CHECK(baseline_status.ok(),
            "recovery verify passes without concurrent metadata change: " +
                baseline_status.ToString());

        // 扫描中途提交真实同步写 → 必须记为被打断，不得记为通过。
        injected->mutate_once = true;
        lsm::IntegrityReport interrupted;
        const lsm::Status st =
            db.VerifyIntegrity(lsm::IntegrityMode::kRecovery, &interrupted);
        CHECK(injected->mutated && injected->commit_ok,
            "concurrent durable commit fired inside the recovery scan");
        CHECK(st.code() == lsm::Code::kIOError &&
              st.ToString().find("recovery metadata changed during the scan") !=
                  std::string::npos,
            "OK-path anchor recheck reports interrupted scan instead of pass: " +
                st.ToString());

        // 提交完成后锚点已稳定：再次校验必须通过（数据本身没有损坏）。
        injected->mutate_once = false;
        lsm::IntegrityReport after;
        const lsm::Status after_status =
            db.VerifyIntegrity(lsm::IntegrityMode::kRecovery, &after);
        CHECK(after_status.ok(),
            "recovery verify passes again once the anchor is stable: " +
                after_status.ToString());
        std::string value;
        CHECK(db.Get("anchor-key", &value).ok() && value == "anchor-value" &&
              db.Get("concurrent-key", &value).ok() && value == "concurrent-value",
            "anchor-change scan leaves all acknowledged data readable");
        injected->db = nullptr;
    }
}

// B14: 完整性扫描的软时限。装饰随机读文件句柄，每次 Read 前睡固定时长，
// 使扫描确定性地超过时限；必须返回 IOError（scan timed out），不得记成通过，
// 也不得把未完成模式标进 modes_completed。默认（不限时）路径行为不变。
static void TestIntegrityScanTimeout() {
    std::printf("=== integrity scan timeout ===\n");
    struct SlowReadFile : public lsm::RandomAccessFile {
        std::unique_ptr<lsm::RandomAccessFile> inner;
        std::chrono::milliseconds delay;
        SlowReadFile(std::unique_ptr<lsm::RandomAccessFile> f,
            std::chrono::milliseconds d) : inner(std::move(f)), delay(d) {}
        lsm::Status Read(uint64_t offset, size_t n, lsm::Slice* result,
            char* scratch) const override {
            std::this_thread::sleep_for(delay);
            return inner->Read(offset, n, result, scratch);
        }
        uint64_t Size() const override { return inner->Size(); }
        void* NativeHandle() const override { return inner->NativeHandle(); }
    };
    struct SlowReadFs : public test::FaultInjectingFileSystem {
        lsm::FileSystem* real_;  // 基类 base_ 为私有，自持底层指针。
        bool slow = false;
        std::chrono::milliseconds delay{ 6 };
        explicit SlowReadFs(lsm::FileSystem* base)
            : test::FaultInjectingFileSystem(base, std::make_shared<test::FaultPlan>()),
              real_(base) {}
        lsm::Status NewRandomAccessFile(const std::string& path,
            std::unique_ptr<lsm::RandomAccessFile>* result) override {
            std::unique_ptr<lsm::RandomAccessFile> file;
            const lsm::Status st = real_->NewRandomAccessFile(path, &file);
            if (!st.ok()) return st;
            if (slow)
                *result = std::make_unique<SlowReadFile>(std::move(file), delay);
            else
                *result = std::move(file);
            return lsm::Status::OK();
        }
    };
    TmpDir dir("lsm_integrity_scan_timeout");
    lsm::Options opt;
    opt.db_path = dir.Str();
    auto injected = std::make_unique<SlowReadFs>(lsm::FileSystem::Default());
    test::ScopedFileSystemOverride override_fs(injected.get());
    lsm::DB db(opt);
    lsm::WriteOptions synced;
    synced.sync = true;
    for (int i = 0; i < 24; ++i) {
        const std::string key = "timeout-key-" + std::to_string(i);
        CHECK(db.Put(key, std::string(96, 'v'), synced).ok(),
            "timeout fixture durable put");
    }
    CHECK(db.Flush().ok(), "timeout fixture flush");

    // 基线：不限时（默认重载）必须通过（此时慢读装饰未布防）。
    lsm::IntegrityReport baseline;
    const lsm::Status baseline_status =
        db.VerifyIntegrity(lsm::IntegrityMode::kFull, &baseline);
    CHECK(baseline_status.ok(),
        "unlimited scan passes with the slow-read decorator armed off: " +
            baseline_status.ToString());

    // 每次读 6ms × 多块/多段，1ms 时限确定性超时。
    injected->slow = true;
    lsm::IntegrityScanOptions scan;
    scan.timeout_ms = 1;
    lsm::IntegrityReport timed_out;
    const lsm::Status st =
        db.VerifyIntegrity(lsm::IntegrityMode::kFull, &timed_out, scan);
    CHECK(st.code() == lsm::Code::kIOError &&
          st.ToString().find("scan timed out") != std::string::npos,
        "soft deadline interrupts the scan with IOError instead of pass: " +
            st.ToString());
    CHECK(timed_out.modes_requested == static_cast<uint32_t>(lsm::IntegrityMode::kFull) &&
          timed_out.modes_completed != static_cast<uint32_t>(lsm::IntegrityMode::kFull),
        "timed-out scan does not mark all requested modes as completed");
    CHECK(timed_out.first_error_found &&
          timed_out.first_error_message.find("scan timed out") != std::string::npos,
        "timed-out report records the interruption as the first error");
    injected->slow = false;

    // 时限充裕：同一装饰器下大时限必须正常通过（证明超时来自时限而非损坏）。
    lsm::IntegrityScanOptions generous;
    generous.timeout_ms = 60000;
    lsm::IntegrityReport ample;
    const lsm::Status ample_status =
        db.VerifyIntegrity(lsm::IntegrityMode::kFull, &ample, generous);
    CHECK(ample_status.ok() &&
          ample.modes_completed == static_cast<uint32_t>(lsm::IntegrityMode::kFull),
        "generous deadline completes every mode on the same slow filesystem: " +
            ample_status.ToString());
}

// B14: 外部取消标志。在恢复扫描的目录枚举装饰点置位 cancel（确定性命中
// 段级检查点），必须返回 IOError（scan cancelled）；预置位则在入口即中断。
static void TestIntegrityScanCancel() {
    std::printf("=== integrity scan cancel ===\n");
    TmpDir dir("lsm_integrity_scan_cancel");
    lsm::Options opt;
    opt.db_path = dir.Str();
    struct CancelOnListFs : public test::FaultInjectingFileSystem {
        std::string db_path;
        const std::atomic<bool>* flag = nullptr;
        bool arm = false;
        bool fired = false;
        explicit CancelOnListFs(lsm::FileSystem* base)
            : test::FaultInjectingFileSystem(base, std::make_shared<test::FaultPlan>()) {}
        lsm::Status GetChildren(const std::string& d,
            std::vector<std::string>* result) override {
            if (arm && !fired && d == db_path && flag != nullptr) {
                fired = true;
                const_cast<std::atomic<bool>*>(flag)->store(
                    true, std::memory_order_release);
            }
            return test::FaultInjectingFileSystem::GetChildren(d, result);
        }
    };
    auto injected = std::make_unique<CancelOnListFs>(lsm::FileSystem::Default());
    injected->db_path = dir.Str();
    test::ScopedFileSystemOverride override_fs(injected.get());
    lsm::DB db(opt);
    lsm::WriteOptions synced;
    synced.sync = true;
    CHECK(db.Put("cancel-key", "cancel-value", synced).ok(),
        "cancel fixture durable put");

    // 预置位：入口检查点立即中断，不触碰任何扫描 I/O。
    std::atomic<bool> pre_cancelled{ true };
    lsm::IntegrityScanOptions pre;
    pre.cancel = &pre_cancelled;
    lsm::IntegrityReport pre_report;
    const lsm::Status pre_status =
        db.VerifyIntegrity(lsm::IntegrityMode::kFull, &pre_report, pre);
    CHECK(pre_status.code() == lsm::Code::kIOError &&
          pre_status.ToString().find("scan cancelled") != std::string::npos,
        "pre-set cancel flag interrupts at the entry checkpoint: " +
            pre_status.ToString());
    CHECK(pre_report.modes_completed == 0,
        "pre-cancelled scan completes no mode");

    // 扫描中途置位：恢复扫描枚举目录时确定性触发，段级检查点必须中断。
    std::atomic<bool> mid_cancel{ false };
    injected->flag = &mid_cancel;
    injected->arm = true;
    lsm::IntegrityScanOptions mid;
    mid.cancel = &mid_cancel;
    lsm::IntegrityReport mid_report;
    const lsm::Status mid_status =
        db.VerifyIntegrity(lsm::IntegrityMode::kRecovery, &mid_report, mid);
    CHECK(injected->fired, "cancel flag was set inside the recovery scan");
    CHECK(mid_status.code() == lsm::Code::kIOError &&
          mid_status.ToString().find("scan cancelled") != std::string::npos,
        "mid-scan cancel interrupts with IOError instead of pass: " +
            mid_status.ToString());
    CHECK((mid_report.modes_completed &
           static_cast<uint32_t>(lsm::IntegrityMode::kRecovery)) == 0,
        "cancelled recovery scan does not claim the recovery mode");
    injected->arm = false;

    // 取消解除后（新标志）同一库必须恢复通过。
    std::atomic<bool> clear{ false };
    lsm::IntegrityScanOptions again;
    again.cancel = &clear;
    lsm::IntegrityReport after;
    const lsm::Status after_status =
        db.VerifyIntegrity(lsm::IntegrityMode::kFull, &after, again);
    CHECK(after_status.ok() &&
          after.modes_completed == static_cast<uint32_t>(lsm::IntegrityMode::kFull),
        "scan passes again once cancellation is cleared: " + after_status.ToString());
    std::string value;
    CHECK(db.Get("cancel-key", &value).ok() && value == "cancel-value",
        "cancelled scans leave acknowledged data readable");
}

// B15: 报告补全——扫描字节数、Version 身份标识、第一错误文件/偏移。
// 物理损坏注入到已知数据块起点，断言 first_error_offset 精确命中该块。
static void TestIntegrityReportFields() {
    std::printf("=== integrity report fields ===\n");
    TmpDir dir("lsm_integrity_report_fields");
    lsm::Options opt;
    opt.db_path = dir.Str();
    uint64_t total_sst_bytes = 0;
    std::string sst_path;
    {
        lsm::DB db(opt);
        lsm::WriteOptions synced;
        synced.sync = true;
        // 字典序递增写入，flush 产出有序多块 SST（首块偏移恒 0）。
        for (int i = 0; i < 48; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "report-key-%04d", i);
            CHECK(db.Put(key, std::string(200, 'x'), synced).ok(),
                "report fixture durable put");
        }
        // flush 前 WAL 仍有已同步数据：此时核对 wal_bytes_scanned 才有非零口径。
        lsm::IntegrityReport pre_flush;
        const lsm::Status pre_status =
            db.VerifyIntegrity(lsm::IntegrityMode::kRecovery, &pre_flush);
        CHECK(pre_status.ok() && pre_flush.wal_bytes_scanned > 0 &&
              pre_flush.wal_segments_checked >= 1,
            "wal_bytes_scanned accumulates replayed segment sizes before flush: " +
                pre_status.ToString());
        CHECK(db.Flush().ok(), "report fixture flush");
    }
    for (const auto& entry : fs::directory_iterator(dir.p)) {
        if (entry.path().extension() == ".sst") {
            sst_path = entry.path().string();
            total_sst_bytes += fs::file_size(entry.path());
        }
    }
    CHECK(!sst_path.empty() && total_sst_bytes > 0,
        "report fixture has at least one on-disk SST");
    if (sst_path.empty()) return;

    auto db = lsm::DB::OpenReadOnly(opt);
    lsm::IntegrityReport ok_report;
    const lsm::Status ok_status =
        db->VerifyIntegrity(lsm::IntegrityMode::kFull, &ok_report);
    CHECK(ok_status.ok(), "report fixture full verification passes: " +
        ok_status.ToString());
    CHECK(ok_report.sst_bytes_scanned == total_sst_bytes,
        "sst_bytes_scanned equals the sum of live SST file sizes");
    CHECK(ok_report.version_file_count == ok_report.sst_files_checked &&
          ok_report.version_file_count > 0,
        "version_file_count matches the pinned Version live file count");
    CHECK(ok_report.version_manifest_number > 0,
        "version_manifest_number identifies the pinned MANIFEST");
    CHECK(ok_report.wal_segments_checked >= 1,
        "post-flush recovery scan still checks published WAL segments");
    CHECK(!ok_report.first_error_found,
        "successful scan reports no first error");

    // 解析 Footer → 首个索引项 → 第一个数据块的文件偏移（块句柄 offset 字段）。
    uint64_t block_offset = 0;
    {
        std::ifstream in(sst_path, std::ios::binary);
        std::string bytes((std::istreambuf_iterator<char>(in)),
            std::istreambuf_iterator<char>());
        bool parsed = false;
        if (bytes.size() >= lsm::kFooterSize + 20) {
            const size_t footer = bytes.size() - lsm::kFooterSize;
            uint64_t index_off = 0, index_size = 0;
            std::memcpy(&index_off, bytes.data() + footer, sizeof(index_off));
            std::memcpy(&index_size, bytes.data() + footer + 8, sizeof(index_size));
            if (index_off + 20 <= bytes.size() && index_size >= 20) {
                std::memcpy(&block_offset, bytes.data() + index_off + 4,
                    sizeof(block_offset));
                parsed = block_offset + 1 <= footer;
            }
        }
        CHECK(parsed, "report fixture parses the first data block handle offset");
        if (!parsed) return;
    }
    {
        std::fstream file(sst_path, std::ios::in | std::ios::out | std::ios::binary);
        file.seekp(static_cast<std::streamoff>(block_offset));
        char byte = 0;
        file.read(&byte, 1);
        byte ^= 0x01;
        file.seekp(static_cast<std::streamoff>(block_offset));
        file.write(&byte, 1);
        file.flush();
        CHECK(file.good(), "report fixture flips one byte at the known block offset");
    }
    // 重开只读实例使 TableReader 反映损坏后的打开视图（CRC 校验在读块时触发）。
    // 契约（db.h OpenReadOnly / B16）：恢复期首块抽样校验发现物理损坏必须
    // fail-closed 拒开——OpenReadOnly 抛异常且不产生半开实例。夹具不得假设
    // 损坏库能打开后再由 VerifyIntegrity 报错：未捕获异常会经 CRT
    // terminate→__fastfail（0xC0000409）杀死测试进程，这不是产品内存缺陷。
    db.reset();
    bool reopen_rejected = false;
    std::string reopen_reason;
    try {
        db = lsm::DB::OpenReadOnly(opt);
    } catch (const std::exception& e) {
        reopen_rejected = true;
        reopen_reason = e.what();
    }
    CHECK(reopen_rejected && !db,
        "damaged data block fails the open-time sampled check: OpenReadOnly "
        "throws fail-closed without a half-open instance");
    CHECK(reopen_reason.find("checksum mismatch") != std::string::npos,
        "rejection carries the physical corruption detail: " + reopen_reason);
    // 定位口径与 IntegrityReport.first_error_* 一致：错误消息点名损坏 SST
    // 文件号与首个数据块的文件内偏移。
    const std::string sst_name = fs::path(sst_path).filename().string();
    const std::string sst_number = sst_name.substr(0, sst_name.size() - 4);
    CHECK(reopen_reason.find("SST " + sst_number) != std::string::npos &&
          reopen_reason.find("offset " + std::to_string(block_offset)) != std::string::npos,
        "rejection pinpoints the damaged SST number and first data block offset");
}

// B16: SST 结构注入矩阵——restart 数组/shared 前缀/InternalKey 域/极值序列号/
// 未知压缩类型/解压失败/整体截断，外加多版本跨块与 meta-only 正例。
// 改块体后重算 trailer CRC，使失败归因于结构/域校验而不是 CRC 兜底。
static void TestSstStructuralInjectionMatrix() {
    std::printf("=== SST structural injection matrix (B16) ===\n");

    // 功能: 重算块体 CRC 写回 trailer（trailer = 1B 类型 + 4B crc，类型字节不动）。
    const auto reseal_crc = [](std::string* bytes, uint64_t off, uint64_t size) {
        const uint32_t crc = lsm::CRC32C::Compute(
            bytes->data() + off, static_cast<size_t>(size));
        std::memcpy(bytes->data() + off + size + 1, &crc, sizeof(crc));
    };
    // 功能: 解析第 entry 个索引项的数据块句柄（offset 在 entry+4，size 在 entry+12）。
    const auto block_handle = [](const SstIndexFixture& f, size_t entry,
            uint64_t* off, uint64_t* size) {
        const size_t e = f.entry_offsets[entry];
        std::memcpy(off, f.bytes.data() + e + 4, sizeof(*off));
        std::memcpy(size, f.bytes.data() + e + 12, sizeof(*size));
    };
    // 功能: 结构损坏后任何通路都不得静默接受坏数据。契约分层（sstable.h
    // ValidateKeyRange 声明注释）：单文件 Open 只做索引级校验、块体懒解析，
    // 块体损坏时 Open 可以成功，但全量完整性校验必须响亮拒绝；DB 重开
    // （OpenBatch+Recover 首块抽样）必须 fail-closed。g) 截断在 ParseMeta
    // 阶段即被拒，Open 返回空同样合规——两种拒绝时机都接受。
    const auto expect_rejected = [](const SstIndexFixture& f, const lsm::Options& opt,
            const char* what) {
        auto reader = lsm::TableReader::Open(f.path.string(), nullptr);
        if (reader) {
            const lsm::Status full = reader->ValidateFullIntegrity();
            CHECK(full.IsCorruption(),
                std::string(what) + ": full integrity rejects what lazy open accepted: " +
                    full.ToString());
            reader.reset();
        }
        bool rejected = false;
        try {
            lsm::DB reopened(opt);
        } catch (const std::exception&) {
            rejected = true;
        }
        CHECK(rejected, std::string(what) + ": DB reopen rejects");
    };

    // a) restart 计数清零：块构造层即判坏；首块损坏使开库抽样校验同样拒开。
    {
        TmpDir dir("lsm_b16_restart_count");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt), "a) fixture builds");
        SstIndexFixture f;
        CHECK(LoadSstIndexFixture(dir.p, &f), "a) fixture loads");
        uint64_t off = 0, size = 0;
        block_handle(f, 0, &off, &size);
        const uint32_t zero = 0;
        std::memcpy(f.bytes.data() + off + size - 4, &zero, sizeof(zero));
        reseal_crc(&f.bytes, off, size);
        CHECK(WriteWholeFile(f.path, f.bytes), "a) corruption written");
        expect_rejected(f, opt, "a) zero num_restarts");
    }
    // b) restart 条目 shared 前缀非 0：重启点必须完整键。
    {
        TmpDir dir("lsm_b16_restart_shared");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt), "b) fixture builds");
        SstIndexFixture f;
        CHECK(LoadSstIndexFixture(dir.p, &f), "b) fixture loads");
        uint64_t off = 0, size = 0;
        block_handle(f, 0, &off, &size);
        f.bytes[static_cast<size_t>(off)] = static_cast<char>(1);  // shared: 0 → 1
        reseal_crc(&f.bytes, off, size);
        CHECK(WriteWholeFile(f.path, f.bytes), "b) corruption written");
        expect_rejected(f, opt, "b) restart entry with nonzero shared prefix");
    }
    // c) InternalKey 类型字节改 0xFE：域校验拒绝（值字节避开 CRC 归因）。
    {
        TmpDir dir("lsm_b16_internal_key_type");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt), "c) fixture builds");
        SstIndexFixture f;
        CHECK(LoadSstIndexFixture(dir.p, &f), "c) fixture loads");
        uint64_t off = 0, size = 0;
        block_handle(f, 0, &off, &size);
        // 首条 entry: varint(shared=0)+varint(non_shared)+varint(value_len)=3B 头，
        // key = "index-key-0000"(14B) + 8B 大端 tag；类型字节在 key 末尾（低 8 位）。
        const size_t type_byte = static_cast<size_t>(off) + 3 + 14 + 7;
        f.bytes[type_byte] = static_cast<char>(0xFE);
        reseal_crc(&f.bytes, off, size);
        CHECK(WriteWholeFile(f.path, f.bytes), "c) corruption written");
        expect_rejected(f, opt, "c) invalid InternalKey value type");
    }
    // d) 极值序列号：kMaxSequenceNumber 是探测哨兵，不可分配给写入记录。
    {
        TmpDir dir("lsm_b16_sentinel_sequence");
        lsm::Options opt;
        opt.block_size = 34;
        opt.use_bloom = false;
        const fs::path path = dir.p / "910.sst";
        {
            lsm::TableBuilder builder(path.string(), opt);
            builder.Add(lsm::Slice(lsm::MakeInternalKey(
                    "sentinel-key", lsm::kMaxSequenceNumber, lsm::ValueType::kValue)),
                lsm::Slice("v"));
            CHECK(builder.Finish().ok(), "d) sentinel-sequence SST built");
        }
        // ValidateIndexLayout 在索引分隔键就拒绝不可分配序列号（比懒打开
        // 更早、更严的 fail-closed），Open 必须返回空。
        auto reader = lsm::TableReader::Open(path.string(), nullptr);
        CHECK(reader == nullptr,
            "d) sentinel sequence rejected at open-time index validation");
    }
    // e) trailer 压缩类型改未知值（CRC 只盖块体，无需重算）→ 解压分派拒绝。
    {
        TmpDir dir("lsm_b16_unknown_compression");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt), "e) fixture builds");
        SstIndexFixture f;
        CHECK(LoadSstIndexFixture(dir.p, &f), "e) fixture loads");
        uint64_t off = 0, size = 0;
        block_handle(f, 0, &off, &size);
        f.bytes[static_cast<size_t>(off + size)] = static_cast<char>(7);
        CHECK(WriteWholeFile(f.path, f.bytes), "e) corruption written");
        bool rejected = false;
        std::string message;
        try {
            lsm::DB reopened(opt);
            std::string got;
            const lsm::Status st = reopened.Get("index-key-0000", &got);
            rejected = st.IsCorruption();
            message = st.ToString();
        } catch (const std::exception& e) {
            rejected = true;
            message = e.what();
        }
        CHECK(rejected && message.find("unknown compression type") != std::string::npos,
            "e) unknown compression type is rejected loudly: " + message);
    }
    // f) LZ4 压缩块体字节翻转+重算 CRC → 解压失败必须响亮拒绝。
    if (lsm::IsCompressionAvailable(lsm::CompressionType::kLZ4)) {
        TmpDir dir("lsm_b16_lz4_corruption");
        lsm::Options opt;
        opt.db_path = dir.Str();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.block_size = 4096;
        opt.compression = lsm::CompressionType::kLZ4;
        opt.level0_trigger = 1000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            for (int i = 0; i < 24; ++i) {
                char key[32];
                std::snprintf(key, sizeof(key), "lz4-key-%04d", i);
                CHECK(db.Put(key, std::string(512, 'c')).ok(), "f) put");
            }
            CHECK(db.Flush().ok(), "f) flush");
        }
        SstIndexFixture f;
        CHECK(LoadSstIndexFixture(dir.p, &f), "f) fixture loads");
        uint64_t off = 0, size = 0;
        block_handle(f, 0, &off, &size);
        CHECK(f.bytes[static_cast<size_t>(off + size)] ==
              static_cast<char>(lsm::CompressionType::kLZ4),
            "f) first block is actually LZ4-compressed");
        f.bytes[static_cast<size_t>(off + size / 2)] ^= 0x55;
        reseal_crc(&f.bytes, off, size);
        CHECK(WriteWholeFile(f.path, f.bytes), "f) corruption written");
        bool rejected = false;
        std::string message;
        try {
            lsm::DB reopened(opt);
            std::string got;
            const lsm::Status st = reopened.Get("lz4-key-0000", &got);
            rejected = st.IsCorruption();
            message = st.ToString();
        } catch (const std::exception& e) {
            rejected = true;
            message = e.what();
        }
        CHECK(rejected && message.find("decompression failed") != std::string::npos,
            "f) corrupted LZ4 stream is rejected loudly: " + message);
    } else {
        std::printf("[ SKIP ] f) LZ4 not linked in this build\n");
    }
    // g) 整体截断一半：Footer 丢失，单文件与开库都必须拒绝。
    {
        TmpDir dir("lsm_b16_whole_truncation");
        lsm::Options opt;
        CHECK(CreateMultiBlockIndexFixture(dir, &opt), "g) fixture builds");
        SstIndexFixture f;
        CHECK(LoadSstIndexFixture(dir.p, &f), "g) fixture loads");
        f.bytes.resize(f.bytes.size() / 2);
        CHECK(WriteWholeFile(f.path, f.bytes), "g) truncation written");
        expect_rejected(f, opt, "g) half-truncated SST");
    }
    // h) 正例：同 user key 多版本跨块，Get 取最新且全量校验通过。
    {
        TmpDir dir("lsm_b16_multiversion_cross_block");
        lsm::Options opt;
        opt.db_path = dir.Str();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.block_size = 64;  // 每条 ~110B，强制每版本独立成块
        opt.level0_trigger = 1000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            for (int i = 0; i < 6; ++i)
                CHECK(db.Put("mv-key", "version-" + std::to_string(i)).ok(),
                    "h) versioned put");
            CHECK(db.Flush().ok(), "h) flush");
        }
        SstIndexFixture f;
        CHECK(LoadSstIndexFixture(dir.p, &f) && f.entry_offsets.size() >= 2,
            "h) versions span multiple data blocks");
        {
            lsm::DB db(opt);
            std::string got;
            const lsm::Status st = db.Get("mv-key", &got);
            CHECK(st.ok() && got == "version-5", "h) Get returns the newest version");
        }
        auto reader = lsm::TableReader::Open(f.path.string(), nullptr);
        CHECK(reader && reader->ValidateFullIntegrity().ok(),
            "h) full integrity accepts multi-version cross-block SST");
    }
    // i) 正例：仅 DeleteRange 的 meta-only SST 可开库且 kLiveSst 通过。
    {
        TmpDir dir("lsm_b16_meta_only_sst");
        lsm::Options opt;
        opt.db_path = dir.Str();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.level0_trigger = 1000;
        opt.bg_interval_ms = 60000;
        {
            lsm::DB db(opt);
            CHECK(db.DeleteRange("aa", "zz").ok(), "i) range delete");
            CHECK(db.Flush().ok(), "i) flush");
        }
        auto db = lsm::DB::OpenReadOnly(opt);
        lsm::IntegrityReport report;
        const lsm::Status st =
            db->VerifyIntegrity(lsm::IntegrityMode::kLiveSst, &report);
        CHECK(st.ok() && report.sst_files_checked >= 1,
            "i) meta-only SST passes the live SST scan: " + st.ToString());
        std::string got;
        CHECK(db->Get("aa", &got).IsNotFound(), "i) range delete stays effective");
    }
}

// ---------------- main ----------------
static int VerifyExistingDatabase(const std::string& path, lsm::IntegrityMode mode) {
    try {
        lsm::Options opt;
        opt.db_path = path;
        auto db = lsm::DB::OpenReadOnly(opt);
        lsm::IntegrityReport report;
        const lsm::Status status = db->VerifyIntegrity(mode, &report);
        if (!status.ok()) {
            std::fprintf(stderr, "[VERIFY FAIL] %s\n", status.ToString().c_str());
            return 1;
        }
        std::printf("[VERIFY PASS] db=%s modes_completed=%u sst_files=%llu data_blocks=%llu "
            "wal_segments=%llu wal_durable_records=%llu keys_crosschecked=%llu "
            "not_proven=external_model,isolated_memtable,obsolete_wal\n",
            path.c_str(),
            report.modes_completed,
            static_cast<unsigned long long>(report.sst_files_checked),
            static_cast<unsigned long long>(report.data_blocks_checked),
            static_cast<unsigned long long>(report.wal_segments_checked),
            static_cast<unsigned long long>(report.wal_durable_records),
            static_cast<unsigned long long>(report.keys_crosschecked));
        if (report.modes_completed != static_cast<uint32_t>(mode)) {
            std::fprintf(stderr, "[VERIFY FAIL] completed modes do not match the request\n");
            return 1;
        }
        return 0;
    }
    catch (const std::exception& e) {
        std::fprintf(stderr, "[VERIFY ERROR] %s\n", e.what());
        return 1;
    }
}

static lsm::IntegrityMode ParseIntegrityMode(const std::string& mode) {
    if (mode == "full") return lsm::IntegrityMode::kFull;
    if (mode == "sst") return lsm::IntegrityMode::kLiveSst;
    if (mode == "recovery") return lsm::IntegrityMode::kRecovery;
    if (mode == "readpath") return lsm::IntegrityMode::kReadPath;
    std::fprintf(stderr, "unknown --mode %s\n", mode.c_str());
    std::exit(2);
}

int main(int argc, char** argv) {
    if (argc == 3 && std::string(argv[1]) == "--crash-child")
        return RunCrashRecoveryChild(argv[2]);
    if (argc >= 3 && std::string(argv[1]) == "--db") {
        lsm::IntegrityMode mode = lsm::IntegrityMode::kFull;
        if (argc == 5 && std::string(argv[3]) == "--mode")
            mode = ParseIntegrityMode(argv[4]);
        else if (argc != 3) {
            std::fprintf(stderr,
                "usage: test_data_integrity [--db PATH [--mode full|sst|recovery|readpath]]\n");
            return 2;
        }
        return VerifyExistingDatabase(argv[2], mode);
    }
    if (argc == 2 && (std::string(argv[1]) == "--help" ||
        std::string(argv[1]) == "-h")) {
        std::printf("usage: test_data_integrity [--db PATH [--mode full|sst|recovery|readpath]]\n"
            "  no arguments: run temporary-database regression suite\n"
            "  --db PATH: read-only verification. Default mode is full.\n"
            "  full does not prove an external reference model, isolated MemTable\n"
            "  contents, or obsolete WAL bytes below the replay floor.\n");
        return 0;
    }
    if (argc != 1) {
        std::fprintf(stderr, "usage: test_data_integrity [--db PATH [--mode full|sst|recovery|readpath]]\n");
        return 2;
    }
    g_executable_path = argv[0];

    TestWalSyncFailureThreeFacts();
    TestCompletionWatermarkFailureRecovery();
    TestFrozenRywBarrierFailClosed();
    TestRywDeterministicOutOfOrderVisibility();
    TestSuperVersionPublicationFailureRecovery();
    TestConcurrentBatchAtomicVisibility();
    TestMergeGetPressure();
    TestMergeOperandRetentionDuringImplicitReads();
    TestMergeOnlySstAndGlobalOperandOrder();
    TestMetaOnlyAutoRotation();
    TestSubcompactionEmptyKeyBoundary();
    TestSubcompactionMergeMetadataUnique();
    TestSubcompactionRangeTombstoneBoundary();
    TestCompactionFilterDropLatest();
    TestCompactionFilterSnapshotPreservation();
    TestSnapshotCreationDuringCompactionFilter();
    TestMetaRangeTombstoneIndex();
    TestDeleteRangePersistent();
    TestIteratorFrozenView();
    TestSstMetadataCorruption();
    TestSstIndexLayoutCorruption();
    TestSstFullIntegrityAcrossBlockBoundaries();
    TestFullIntegrityBypassesBlockCache();
    TestFullIntegrityBypassesMetaCache();
    TestFullIntegrityDetectsMetaCacheDivergence();
    TestFullIntegrityBypassesFooterCache();
    TestFullIntegrityBypassesIndexCache();
    TestFullIntegrityDetectsBloomFalseNegative();
    TestDbVerifyIntegrityApi();
    TestRuntimeIntegrityModes();
    TestRecoveryVerifyAnchorChangeDuringScan();
    TestIntegrityScanTimeout();
    TestIntegrityScanCancel();
    TestIntegrityReportFields();
    TestSstStructuralInjectionMatrix();
    TestLegacyMetaWithoutTrailerCompatibility();
    TestMergeOperatorFailurePropagation();
    TestIteratorOwnsMergeOperator();
    TestConfigDifferential();
    TestMultiRestart();
    TestProcessCrashRecoveryAgainstModel();
    TestSnapshotCombo();
    TestSpecialValues();
    TestSingleKeyChain();

    std::printf("\n=== 数据完整性核查汇总: PASS=%d BUG=%d FAIL=%d ===\n",
        g_pass, g_bug, g_fail);
    // BUG = 已检测到真实数据完整性缺陷；FAIL = 其它断言失败。两者都必须阻塞 CI。
    return (g_fail > 0 || g_bug > 0) ? 1 : 0;
}
