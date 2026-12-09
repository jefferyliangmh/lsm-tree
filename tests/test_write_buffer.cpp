// ============================================================================
// 文件: tests/test_write_buffer.cpp
// 模块: 全局 memtable 内存预算（write_buffer_size）验证
// 职责: 验证 write_buffer_size 字节预算触发写路径 stop 背压，且数据正确。
// ============================================================================
#include <cstdio>
#include <filesystem>
#include <string>

#include "lsm/db.h"
#include "lsm/options.h"

namespace fs = std::filesystem;

static int g_failures = 0;
#define CHECK(c, what) do { \
    if (c) std::printf("[  OK  ] %s\n", what); \
    else { std::printf("[ FAIL ] %s\n", what); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

int main() {
    try {
        const fs::path root = fs::temp_directory_path() / "lsm_write_buffer_test";
        std::error_code ec;
        fs::remove_all(root, ec);
        fs::create_directories(root, ec);

        lsm::Options opt;
        opt.db_path = (root / "db").string();
        opt.memtable_bytes = 1ull * 1024 * 1024;     // 1MB memtable，快速轮转
        // 字节预算 = 单表大小：1 个 immutable（1MB）即触发 stop，不依赖 flush
        // 慢（flush 快的环境下 2MB 预算要堆 2 个 immutable 才超，实测 WSL 下
        // flush 追得上、永不堆积、write_stops==0）。
        opt.write_buffer_size = 1ull * 1024 * 1024;  // 1MB 字节预算，单表即触发
        opt.immutable_stop_threshold = 100;          // 数量档放宽，让字节档主导
        lsm::DB db(opt);

        // 写 8MB（1KB × 8000），触发约 8 次轮转；字节预算 2MB 会触发 stop 停等。
        bool all_ok = true;
        for (int i = 0; i < 8000; ++i) {
            if (!db.Put("key_" + std::to_string(i), std::string(1024, 'v')).ok()) {
                all_ok = false;
                break;
            }
        }
        CHECK(all_ok, "8000 条 1KB 写全部成功");
        std::string v;
        CHECK(db.Get("key_0", &v).ok(), "key_0 可读");
        CHECK(db.Get("key_7999", &v).ok(), "key_7999 可读");
        CHECK(db.GetStats().write_stops > 0, "字节预算触发停等（write_stops>0）");

        fs::remove_all(root, ec);
        if (g_failures) {
            std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
            return 1;
        }
        std::printf("\n[PASS] write buffer tests\n");
        return 0;
    } catch (const std::exception& e) {
        std::printf("EXCEPTION: %s\n", e.what());
        return 2;
    }
}
