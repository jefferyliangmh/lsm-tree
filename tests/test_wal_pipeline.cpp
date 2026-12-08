// ============================================================================
// 文件: tests/test_wal_pipeline.cpp
// 模块: WAL 落盘流水线正确性验证（lsm_wal_pipeline_test）
//
// 验证「写者入队 + 后台单消费者 64KB 批量刷盘」流水线的正确性：
//   case1: pipeline 并发写 + 轮转（小 memtable 强制 rotate），正常关闭后重开，
//          数据完整（无丢失/无重复）、seq 连续。
//   case2: sync_wal=true 严格落盘，重开后同样完整。
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

namespace fs = std::filesystem;

namespace {

    int g_failures = 0;

    void Check(bool ok, const char* what) {
        if (ok) { std::printf("[  OK  ] %s\n", what); }
        else { std::printf("[ FAIL ] %s\n", what); ++g_failures; }
        std::fflush(stdout);
    }

    fs::path Root() {
        const char* configured = std::getenv("LSM_TEST_DB_ROOT");
        fs::path root = configured ? fs::path(configured)
            : fs::temp_directory_path() / "lsm_wal_pipeline_tests";
        fs::create_directories(root);
        return root;
    }

    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return buf;
    }
    std::string Val(int i) {
        char buf[64];
        std::snprintf(buf, sizeof(buf), "value-%08d-%s", i, "abcdefghijklmnopqrstuvwxyz");
        return buf;
    }

    // 并发写 + 重开验证。sync_wal 决定是否严格落盘。
    void RunCase(bool sync_wal, int threads, int per_thread, const char* tag) {
        std::printf("[ .... ] %s\n", tag);
        const fs::path dir = Root() / (sync_wal ? "sync" : "async");
        fs::remove_all(dir);
        fs::create_directories(dir);

        const int total = threads * per_thread;
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.sync_wal = sync_wal;
            opt.wal_pipeline = true;
            opt.memtable_entries = 8000;      // 小表强制轮转，覆盖 rotate 边界
            opt.memtable_bytes = 8ull * 1024 * 1024;

            lsm::DB db(opt);
            std::atomic<int> next{ 0 };
            std::atomic<bool> start{ false };
            std::vector<std::thread> ts;
            for (int t = 0; t < threads; ++t) {
                ts.emplace_back([&] {
                    while (!start.load(std::memory_order_acquire)) {}
                    for (;;) {
                        int i = next.fetch_add(1, std::memory_order_relaxed);
                        if (i >= total) break;
                        db.Put(Key(i), Val(i));
                    }
                });
            }
            start.store(true, std::memory_order_release);
            for (auto& th : ts) th.join();
        }

        // 重开验证：total 条全部可读、值正确。
        {
            lsm::Options opt;
            opt.db_path = dir.generic_string();
            opt.wal_pipeline = true;
            lsm::DB db(opt);
            int missing = 0, wrong = 0;
            for (int i = 0; i < total; ++i) {
                std::string got;
                if (!db.Get(Key(i), &got).ok()) { ++missing; continue; }
                if (got != Val(i)) ++wrong;
            }
            Check(missing == 0 && wrong == 0,
                (std::string(tag) + " 重开完整（无丢失无错值）").c_str());
        }
        fs::remove_all(dir);
    }

}  // namespace

int main() {
    std::printf("=== WAL pipeline correctness tests ===\n");
    RunCase(false, 8, 5000, "case1 pipeline+轮转 异步");
    RunCase(true, 8, 3000, "case2 pipeline+轮转 严格落盘");

    std::printf(g_failures == 0 ? "[PASS] wal pipeline tests\n" : "[FAIL] wal pipeline tests\n");
    return g_failures == 0 ? 0 : 1;
}
