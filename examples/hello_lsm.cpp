// ============================================================================
// 文件: examples/hello_lsm.cpp
// 模块: A.6 最小集成示例（下游按库集成的验收样本）
// 职责: 演示 find_package(lsm) + target_link_libraries(app PRIVATE lsm::lsm)
//       之后的完整最小闭环——建库 → Put/Get/Delete → Flush → 关库重开 →
//       验证持久化数据。不依赖仓库内任何测试支撑代码，只用公共头文件，
//       因此它同时验证了"安装出来的头文件集合是自足的"。
//
// 用法: hello_lsm [db目录]   （缺省 ./hello_lsm_db）
// 成功: 打印 "hello_lsm: OK" 并返回 0；任何一步失败打印原因返回 1。
// ============================================================================
#include <cstdio>
#include <string>

#include "lsm/db.h"
#include "lsm/options.h"
#include "lsm/status.h"

namespace {

    // 断言辅助：Status 非 OK 即打印上下文并退出（示例代码从简，不用异常）。
    void Check(const lsm::Status& s, const char* step) {
        if (!s.ok()) {
            std::fprintf(stderr, "hello_lsm: %s failed: %s\n", step, s.ToString().c_str());
            std::exit(1);
        }
    }

    // 点查辅助：要求命中且值相等，否则失败退出。
    void ExpectValue(lsm::DB* db, const std::string& key, const std::string& want) {
        std::string got;
        Check(db->Get(key, &got), "Get");
        if (got != want) {
            std::fprintf(stderr, "hello_lsm: value mismatch for %s\n", key.c_str());
            std::exit(1);
        }
    }

} // namespace

int main(int argc, char** argv) {
    lsm::Options opt;
    opt.db_path = (argc > 1) ? argv[1] : "./hello_lsm_db";
    opt.sync_wal = true;   // 示例演示最强持久化口径：每条写入返回前 WAL 落盘

    try {
        // 第一阶段：建库（目录不存在会自动创建）并写入三条数据 + 一个墓碑。
        {
            lsm::DB db(opt);
            Check(db.Put("hello", "lsm"), "Put hello");
            Check(db.Put("foo", "bar"), "Put foo");
            Check(db.Put("tmp", "will-be-deleted"), "Put tmp");
            Check(db.Delete("tmp"), "Delete tmp");
            ExpectValue(&db, "hello", "lsm");
            // Flush 把 memtable 刷成 SSTable，走完整的 MANIFEST 提交链路。
            Check(db.Flush(), "Flush");
        } // 析构：关后台线程、释放目录锁

        // 第二阶段：重开同一目录，验证数据经过 WAL/MANIFEST 恢复后仍然完整。
        {
            lsm::DB db(opt);
            ExpectValue(&db, "hello", "lsm");
            ExpectValue(&db, "foo", "bar");
            std::string got;
            lsm::Status s = db.Get("tmp", &got);
            if (!s.IsNotFound()) {
                std::fprintf(stderr, "hello_lsm: deleted key resurrected\n");
                return 1;
            }
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "hello_lsm: open failed: %s\n", e.what());
        return 1;
    }

    std::printf("hello_lsm: OK\n");
    return 0;
}