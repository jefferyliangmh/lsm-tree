// ============================================================================
// 文件: tests/test_concurrent_write.cpp
// 模块: 并发写专项测试（lsm_test_concurrent_write）
// 职责: 三个并发场景的正确性守护——
//   (1) 8 线程并发 Put（大 memtable，无轮转干扰）+ WAL 重启恢复；
//   (2) 4 线程并发 Put 且频繁轮转（500 条/表），覆盖写与 rotate 交错；
//   (3) 4 线程按步长分片并发 Delete，tombstone 全覆盖生效。
//
// 设计要点:
//   - 键空间按线程号隔离（k<t>_<i>），值可精确重构——每条写入都能
//     逐字节断言，任何丢失/串值立即暴露。
//   - 场景 (1) 刻意调大 memtable（100 万条/64MiB）隔离轮转因素，
//     单测组提交协议本身；场景 (2) 反向调小逼出轮转竞争。
// 注意事项: 平台分支仅限临时目录选择；db 析构后再删目录。
// ============================================================================
#include <atomic>
#include <cstdio>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>
#include "lsm/db.h"

#ifdef _WIN32
#include <windows.h>
#endif

static int failures = 0;   // 失败断言计数（决定退出码）
// 轻量断言：失败打印条件与行号并计数，不中断用例。
#define CHECK(cond) do { \
    if (!(cond)) { std::fprintf(stderr, "FAIL: %s (line %d)\n", #cond, __LINE__); ++failures; } \
} while (0)

// 功能: 生成并清空唯一测试目录（lsm_conc_<n>）。
// 平台分支仅限临时目录选择。
static std::string FreshPath(const char* n) {
    std::filesystem::path path;
#ifdef _WIN32
    char tmp[MAX_PATH] = {};
    ::GetTempPathA(MAX_PATH, tmp);
    path = std::filesystem::path(tmp) / (std::string("lsm_conc_") + n);
#else
    path = std::filesystem::path("/tmp") / (std::string("lsm_conc_") + n);
#endif
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    return path.string();
}

// 验证意图: 纯并发写（无轮转）下组提交协议不丢写、不串值；
// 关闭重开后 WAL 回放恢复全部 8000 键。
static void TestConcurrentPut() {
    lsm::Options opt;
    opt.db_path = FreshPath("put");
    // 大表（100 万条/64MiB）: 8000 条写入全程零轮转，隔离测组提交。
    opt.memtable_entries = 1000000;
    opt.memtable_bytes = 64ull * 1024 * 1024;
    opt.sync_wal = false;

    {
        lsm::DB db(opt);
        constexpr int kThreads = 8;      // 8 写者：足以形成 leader/follower 竞争
        constexpr int kPerThread = 1000;
        std::vector<std::thread> threads;
        // 循环: 每线程写独占键 k<t>_<i>，值含全局序号可精确重构。
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&db, t] {
                for (int i = 0; i < kPerThread; ++i) {
                    std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                    std::string value = "v" + std::to_string(t * kPerThread + i);
                    CHECK(db.Put(key, value).ok());
                }
            });
        }
        for (auto& th : threads) th.join();

        // 双层循环: 8000 键逐条精确校验（内存态）。
        for (int t = 0; t < kThreads; ++t) {
            for (int i = 0; i < kPerThread; ++i) {
                std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                std::string value;
                CHECK(db.Get(key, &value).ok());
                CHECK(value == "v" + std::to_string(t * kPerThread + i));
            }
        }
    }

    // 重开验证 WAL 恢复
    {
        lsm::DB db(opt);
        constexpr int kThreads = 8;
        constexpr int kPerThread = 1000;
        // 双层循环: 数据未 flush 成 SST，全部依赖 WAL 回放恢复。
        for (int t = 0; t < kThreads; ++t) {
            for (int i = 0; i < kPerThread; ++i) {
                std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                std::string value;
                CHECK(db.Get(key, &value).ok());
                CHECK(value == "v" + std::to_string(t * kPerThread + i));
            }
        }
    }

    std::error_code ec;
    std::filesystem::remove_all(opt.db_path, ec);
}

// 验证意图: 并发写与 memtable 轮转/后台 flush 交错（500 条即轮转，
// 8000 条 → 约 16 次轮转）时不丢写、不串值。守护 rotate 临界区
//（指针替换持独占锁）与组提交的并发正确性。
static void TestConcurrentPutWithRotation() {
    lsm::Options opt;
    opt.db_path = FreshPath("rotate");
    opt.memtable_entries = 500;
    opt.memtable_bytes = 1ull * 1024 * 1024;

    {
        lsm::DB db(opt);
        constexpr int kThreads = 4;
        constexpr int kPerThread = 2000;
        std::vector<std::thread> threads;
        // 循环: 4 写者各 2000 条独占键，与轮转/flush 并发竞争。
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&db, t] {
                for (int i = 0; i < kPerThread; ++i) {
                    std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                    std::string value = "v" + std::to_string(t * kPerThread + i);
                    CHECK(db.Put(key, value).ok());
                }
            });
        }
        for (auto& th : threads) th.join();

        // 双层循环: 轮转后全部 8000 键仍须精确可读。
        for (int t = 0; t < kThreads; ++t) {
            for (int i = 0; i < kPerThread; ++i) {
                std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                std::string value;
                CHECK(db.Get(key, &value).ok());
                CHECK(value == "v" + std::to_string(t * kPerThread + i));
            }
        }
    }

    std::error_code ec;
    std::filesystem::remove_all(opt.db_path, ec);
}

// 验证意图: 4 线程按步长分片并发 Delete（互不重叠的键子集），
// 全部 1000 键最终 NotFound——tombstone 并发写入不丢、生效完整。
static void TestDeleteConcurrent() {
    lsm::Options opt;
    opt.db_path = FreshPath("del");
    opt.memtable_entries = 1000000;   // 大表隔离轮转因素

    lsm::DB db(opt);
    // 先单线程铺满 1000 键。
    for (int i = 0; i < 1000; ++i)
        CHECK(db.Put("k" + std::to_string(i), "v").ok());

    constexpr int kThreads = 4;
    std::vector<std::thread> threads;
    // 循环: 线程 t 删除 i≡t (mod 4) 的键——分片无重叠，每键恰删一次。
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&db, t] {
            for (int i = t; i < 1000; i += kThreads)
                CHECK(db.Delete("k" + std::to_string(i)).ok());
        });
    }
    for (auto& th : threads) th.join();

    // 校验循环: 全域必须 NotFound（任何残留值=删除丢失）。
    for (int i = 0; i < 1000; ++i) {
        std::string v;
        CHECK(db.Get("k" + std::to_string(i), &v).IsNotFound());
    }

    std::error_code ec;
    std::filesystem::remove_all(opt.db_path, ec);
}

// 功能: 套件入口。顺序跑三个并发场景；返回 0=全过，1=有失败。
int main() {
    TestConcurrentPut();
    TestConcurrentPutWithRotation();
    TestDeleteConcurrent();
    if (failures == 0) std::printf("All concurrent write tests passed\n");
    return failures == 0 ? 0 : 1;
}