// ============================================================================
// 文件: tests/test_direct_io.cpp
// 模块: Direct I/O 读路径验证
// 职责: 验证 use_direct_io_reads 的扇区对齐读正确（读回的数据与原写一致）。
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
        const fs::path root = fs::temp_directory_path() / "lsm_direct_io_test";
        std::error_code ec;
        fs::remove_all(root, ec);
        fs::create_directories(root, ec);

        // 阶段 1：普通写入 + Flush，生成 SST。
        {
            lsm::Options opt;
            opt.db_path = (root / "db").string();
            lsm::DB db(opt);
            for (int i = 0; i < 100; ++i) {
                // value 大小不同，覆盖跨扇区边界的读。
                std::string v(100 + i * 7, static_cast<char>('a' + (i % 26)));
                CHECK(db.Put("key_" + std::to_string(i), v).ok(), "写 key 成功");
            }
            CHECK(db.Flush().ok(), "Flush 生成 SST");
        }

        // 阶段 2：Direct I/O 重开，读回并校验。
        {
            lsm::Options opt;
            opt.db_path = (root / "db").string();
            opt.use_mmap_reads = false;
            opt.use_direct_io_reads = true;
            auto ro = lsm::DB::OpenReadOnly(opt);
            CHECK(ro != nullptr, "Direct I/O 只读打开");
            bool all_ok = true;
            for (int i = 0; i < 100; ++i) {
                std::string v;
                if (!ro->Get("key_" + std::to_string(i), &v).ok()) { all_ok = false; break; }
                std::string expect(100 + i * 7, static_cast<char>('a' + (i % 26)));
                if (v != expect) { all_ok = false; break; }
            }
            CHECK(all_ok, "Direct I/O 读 100 个 key 全部一致");
        }

        fs::remove_all(root, ec);
        if (g_failures) {
            std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
            return 1;
        }
        std::printf("\n[PASS] direct io tests\n");
        return 0;
    } catch (const std::exception& e) {
        std::printf("EXCEPTION: %s\n", e.what());
        return 2;
    }
}
