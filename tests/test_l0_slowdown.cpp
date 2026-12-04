// L0 健康时，immutable 队列到 slowdown 阈值也不给每个 Put 加 1ms。
// 门槛与 intra-L0 相同：L0 文件数 >= max(level0_trigger*2, 4)。
#include "lsm/db.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

namespace {

int g_fails = 0;

void Check(bool ok, const char* msg) {
    if (ok) std::printf("[ PASS ] %s\n", msg);
    else {
        std::printf("[ FAIL ] %s\n", msg);
        ++g_fails;
    }
    std::fflush(stdout);
}

void CheckPolicy() {
    using lsm::DB;
    Check(!DB::ShouldApplyWriteSlowdown(4, 100, 0, 4),
        "slowdown threshold 0 stays off");
    Check(!DB::ShouldApplyWriteSlowdown(1, 100, 2, 4),
        "immutable below threshold does not sleep");
    Check(!DB::ShouldApplyWriteSlowdown(2, 7, 2, 4),
        "healthy L0 does not sleep when immutable is already at 2");
    Check(DB::ShouldApplyWriteSlowdown(2, 8, 2, 4),
        "L0 at 2*trigger sleeps");
    Check(!DB::ShouldApplyWriteSlowdown(2, 3, 2, 2),
        "trigger 2 still waits until 4 L0 files");
    Check(DB::ShouldApplyWriteSlowdown(2, 4, 2, 2),
        "trigger 2 sleeps once L0 reaches 4");
    Check(DB::WriteSlowdownDelayMs(8, 4, 1) == 2,
        "delay scales with l0/trigger");
    Check(DB::WriteSlowdownDelayMs(40, 4, 1) == 5,
        "delay caps at 5ms");
    Check(DB::WriteSlowdownDelayMs(8, 4, 10) == 10,
        "configured delay is not shortened");
}

// L0 门槛抬到 compaction 触发线的两倍之上，并关掉 backlog 短睡。
// 并发写期间若记下 slowdown，采样到的 L0 必须已经到门槛，否则就是
// 旧逻辑「队列一到 2 就睡」。耗时也必须远小于每个 Put 睡 1ms。
void CheckHealthyL0DoesNotSleep(bool lock_free) {
    namespace fs = std::filesystem;
    const fs::path root = fs::temp_directory_path() /
        (lock_free ? "lsm_l0_slowdown_healthy_lf" : "lsm_l0_slowdown_healthy_locked");
    fs::remove_all(root);
    lsm::Options opt;
    opt.db_path = root.string();
    opt.sync_wal = false;
    opt.memtable_entries = 16;
    opt.memtable_bytes = 1u << 20;
    opt.level0_trigger = 8;
    opt.immutable_slowdown_threshold = 2;
    opt.immutable_stop_threshold = 16;
    opt.write_slowdown_delay_ms = 1;
    opt.max_compaction_backlog = 100000;
    opt.lock_free_backpressure = lock_free;
    const size_t gate = 16;  // max(level0_trigger * 2, 4)，trigger = 8

    constexpr int kThreads = 8;
    constexpr int kPerThread = 4000;
    std::atomic<int> errors{ 0 };
    std::atomic<bool> writing{ true };
    std::atomic<size_t> max_l0{ 0 };
    const auto t0 = std::chrono::steady_clock::now();
    {
        lsm::DB db(opt);
        std::thread sampler([&] {
            while (writing.load(std::memory_order_acquire)) {
                const auto stats = db.GetStats();
                const size_t l0 = stats.level_files.empty() ? 0 : stats.level_files[0];
                size_t seen = max_l0.load(std::memory_order_relaxed);
                while (l0 > seen &&
                    !max_l0.compare_exchange_weak(seen, l0, std::memory_order_relaxed)) {
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
        });
        std::vector<std::thread> writers;
        for (int t = 0; t < kThreads; ++t) {
            writers.emplace_back([&, t] {
                for (int i = 0; i < kPerThread; ++i) {
                    const std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                    if (!db.Put(key, "v" + std::to_string(i)).ok())
                        errors.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        for (auto& th : writers) th.join();
        writing.store(false, std::memory_order_release);
        sampler.join();
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        const auto stats = db.GetStats();
        const double ops = (kThreads * kPerThread) * 1000.0 / (ms > 0 ? ms : 1);
        std::printf("  healthy %s: %.0f ops/s, %lld ms, slowdowns=%llu stops=%llu "
            "imm_peak=%zu max_l0=%zu gate=%zu l0_now=%zu\n",
            lock_free ? "lock-free" : "locked", ops,
            static_cast<long long>(ms),
            static_cast<unsigned long long>(stats.write_slowdowns),
            static_cast<unsigned long long>(stats.write_stops),
            stats.immutable_memtables_peak,
            max_l0.load(), gate,
            stats.level_files.empty() ? 0 : stats.level_files[0]);
        Check(errors.load() == 0, lock_free ? "lock-free writes succeed"
                                            : "locked writes succeed");
        // 语义判定（不依赖机器速度）：本场景 L0 从未过门槛（max_l0 < gate），
        // 新逻辑必须一次 slowdown 都不记——旧逻辑「队列一到 2 就睡」会记下
        // 成千上万次。绝对时长受本机 flush/轮转/stop 等待影响（stop 档不在
        // 本用例守护范围），只打印供观测，不作硬门槛。
        Check(stats.write_slowdowns == 0 && max_l0.load() < gate,
            lock_free ? "lock-free burst is not a 1ms-per-put stall"
                      : "locked burst is not a 1ms-per-put stall");
        std::string value;
        Check(db.Get("k0_0", &value).ok() && value == "v0", "value visible before close");
        Check(db.Get("k7_3999", &value).ok() && value == "v3999", "last key visible");
    }
    {
        lsm::DB db(opt);
        std::string value;
        Check(db.Get("k1_100", &value).ok() && value == "v100", "value survives reopen");
    }
    fs::remove_all(root);
}

void CheckWritesStayCorrectWhenL0CanGrow() {
    namespace fs = std::filesystem;
    const fs::path root = fs::temp_directory_path() / "lsm_l0_slowdown_real";
    fs::remove_all(root);
    lsm::Options opt;
    opt.db_path = root.string();
    opt.sync_wal = false;
    opt.memtable_entries = 32;
    opt.memtable_bytes = 1u << 20;
    opt.level0_trigger = 4;
    opt.immutable_slowdown_threshold = 2;
    opt.immutable_stop_threshold = 4;
    opt.write_slowdown_delay_ms = 1;

    constexpr int kKeys = 2000;
    const auto t0 = std::chrono::steady_clock::now();
    {
        lsm::DB db(opt);
        for (int i = 0; i < kKeys; ++i) {
            const std::string key = "k" + std::to_string(i % 500);
            if (i % 17 == 0) {
                if (!db.Delete(key).ok()) {
                    Check(false, "delete");
                    return;
                }
            } else if (!db.Put(key, "v" + std::to_string(i)).ok()) {
                Check(false, "put");
                return;
            }
        }
        Check(db.Flush().ok() && db.Compact().ok(), "flush and compact");
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        const auto stats = db.GetStats();
        std::printf("  realistic: %lld ms, slowdowns=%llu stops=%llu compactions=%llu levels=",
            static_cast<long long>(ms),
            static_cast<unsigned long long>(stats.write_slowdowns),
            static_cast<unsigned long long>(stats.write_stops),
            static_cast<unsigned long long>(stats.compactions));
        for (size_t n : stats.level_files) std::printf(" %zu", n);
        std::printf("\n");
        for (int k = 0; k < 500; ++k) {
            std::string value;
            const auto st = db.Get("k" + std::to_string(k), &value);
            int last = -1;
            for (int i = k; i < kKeys; i += 500) last = i;
            if (last >= 0 && last % 17 == 0) {
                if (st.ok()) {
                    Check(false, "deleted key still visible");
                    return;
                }
            } else if (!st.ok() || value != "v" + std::to_string(last)) {
                Check(false, "latest value mismatch");
                return;
            }
        }
        Check(true, "overwrite and delete survive compaction");
    }
    {
        lsm::DB db(opt);
        std::string value;
        Check(db.Get("k1", &value).ok() && value == "v1501", "reopen sees latest value");
    }
    fs::remove_all(root);
}

}  // namespace

int main() {
    CheckPolicy();
    CheckHealthyL0DoesNotSleep(false);
    CheckHealthyL0DoesNotSleep(true);
    CheckWritesStayCorrectWhenL0CanGrow();
    if (g_fails != 0) {
        std::printf("%d check(s) failed\n", g_fails);
        return 1;
    }
    std::printf("l0 slowdown checks passed\n");
    return 0;
}
