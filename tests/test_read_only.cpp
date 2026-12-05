// ============================================================================
// 文件: tests/test_read_only.cpp
// 模块: 只读打开模式专项验证（lsm_read_only_test，生产化 B.6）
//
// 契约（DB::OpenReadOnly）:
//   ① 只读实例不取 LOCK、不登记进程内互斥——可与同目录读写实例及多个只读
//      实例并存；② 恢复全程零文件改动（不建目录/不建 WAL/不截断/不修复/
//      不删孤儿）；③ Put/Delete/Write/Flush/Compact 一律返回
//      IOError("database is read-only")；④ Get/GetStats 正常可用；
//   ⑤ 库目录必须已存在且有 CURRENT，否则拒开；⑥ 析构不做 final flush/compact。
//
// 各 case 守护点:
//   case1: 已 Flush 库只读打开全键可读；五写接口拒绝且报文一致；GetStats 可用；
//          目录逐文件字节不变；只读关闭后读写重开可续写（数据无损）。
//   case2: 读写实例保持打开（含未刷盘 WAL 数据），同进程只读打开成功且
//          SST+WAL 数据全部可见；只读开/关期间目录字节不变、写者不受影响。
//   case3: 不存在目录拒开且不创建目录；空目录拒开且不落任何文件。
//   case4: MANIFEST 尾部半写 + kTruncateTail——只读仍拒开（永不修复），
//          文件字节不变、不产生 .corrupt-bak 备份。
//   case5: WAL 尾部垃圾（tolerate）——只读打开完整前缀可见，文件不截断。
//   case6: 多个只读实例并存 + 与读写实例共存，各自读取一致。
// 注意事项: 可传 argv[1]=1..6 单跑某个 case；默认全跑。case5 用"故意不析构
//           写者"模拟掉电（保留未固化 WAL），该目录此后不再读写重开。
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"
#include "lsm/write_batch.h"
#include "lsm/write_options.h"
#include "test_support.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace fs = std::filesystem;

namespace {

    int g_failures = 0;   // 失败检查计数（决定退出码）

    // 功能: 打印单项检查结果并计数；fflush 保证崩溃时输出不丢。
    void Check(bool ok, const char* what) {
        if (ok) {
            std::printf("[  OK  ] %s\n", what);
        } else {
            std::printf("[ FAIL ] %s\n", what);
            ++g_failures;
        }
        std::fflush(stdout);
    }

    // 功能: 打印阶段进度标记。
    void Step(const char* what) {
        std::printf("[ .... ] %s\n", what);
        std::fflush(stdout);
    }

    // 功能: 测试数据根目录；LSM_TEST_DB_ROOT 优先（原生文件系统）。
    fs::path Root() {
        const char* configured = std::getenv("LSM_TEST_DB_ROOT");
        fs::path root = configured ? fs::path(configured)
            : fs::temp_directory_path() / "lsm_read_only_tests";
        fs::create_directories(root);
        return root;
    }

    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // 功能: 整文件读入字节串（不存在返回空串；测试文件都很小）。
    std::string ReadBytes(const fs::path& path) {
        std::ifstream in(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in),
            std::istreambuf_iterator<char>());
    }

    // 功能: 向文件末尾追加原始字节（构造尾部半写/损坏用）。
    void AppendBytes(const fs::path& path, const std::string& bytes) {
        std::ofstream app(path, std::ios::binary | std::ios::app);
        app.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }

    // 目录快照: 文件名 → 全量字节。只读契约的核心证据——开/关只读实例
    // 前后快照必须逐项相等（既不新增文件，也不改动任何既有字节）。
    using DirSnapshot = std::map<std::string, std::string>;

    // 功能: 采集目录内全部普通文件的字节快照（按文件名排序，map 天然有序）。
    DirSnapshot Snapshot(const fs::path& dir) {
        DirSnapshot snap;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (entry.is_regular_file())
                snap.emplace(entry.path().filename().generic_string(),
                    ReadBytes(entry.path()));
        }
        return snap;
    }

    // 功能: 建一个已 Flush 的干净库（N 个键进 SST）。
    void MakeFlushedDb(const fs::path& dir, int n) {
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;  // 大表，避免自动轮转干扰
        lsm::DB db(opt);
        for (int i = 0; i < n; ++i) db.Put(Key(i), Val(i));
        auto st = db.Flush();
        Check(st.ok(), "建库 Flush 成功");
    }

    // 功能: 生成指向 dir 的常规选项（大 memtable，避免测试期自动轮转）。
    lsm::Options OptFor(const fs::path& dir) {
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        // 本套件校验「Put 后跨实例只读立即可见 WAL 字节」，依赖 Append
        // 即时下发系统调用；显式关写缓冲隔离该语义（库默认 64KiB 缓冲会
        // 让未 Sync 字节滞留用户态，跨实例重放未必立即可见）。
        opt.write_buffer_bytes = 0;
        return opt;
    }

    // 功能: 校验前 n 个键全部可读且值正确。
    void CheckKeys(lsm::DB& db, int n, const char* what) {
        std::string got;
        bool ok = true;
        for (int i = 0; i < n; ++i) {
            auto st = db.Get(Key(i), &got);
            if (!st.ok() || got != Val(i)) { ok = false; break; }
        }
        Check(ok, what);
    }

    // 功能: 校验 [begin, end) 区间键全部可读且值正确。
    void CheckKeyRange(lsm::DB& db, int begin, int end, const char* what) {
        std::string got;
        bool ok = true;
        for (int i = begin; i < end; ++i) {
            auto st = db.Get(Key(i), &got);
            if (!st.ok() || got != Val(i)) { ok = false; break; }
        }
        Check(ok, what);
    }

    // 功能: 校验五个写接口全部被只读守卫拒绝，且错误报文统一。
    void CheckWritesRejected(lsm::DB& db, const char* prefix) {
        const std::string expect = "database is read-only";
        auto rejected = [&expect](const lsm::Status& st) {
            return !st.ok() && st.ToString().find(expect) != std::string::npos;
        };
        char buf[128];
        std::snprintf(buf, sizeof(buf), "%s Put 拒绝", prefix);
        Check(rejected(db.Put("ro-k", "ro-v")), buf);
        std::snprintf(buf, sizeof(buf), "%s Put(WriteOptions) 拒绝", prefix);
        Check(rejected(db.Put("ro-k", "ro-v", lsm::WriteOptions{})), buf);
        std::snprintf(buf, sizeof(buf), "%s Delete 拒绝", prefix);
        Check(rejected(db.Delete("ro-k")), buf);
        std::snprintf(buf, sizeof(buf), "%s Delete(WriteOptions) 拒绝", prefix);
        Check(rejected(db.Delete("ro-k", lsm::WriteOptions{})), buf);
        lsm::WriteBatch batch;
        batch.Put("ro-k", "ro-v");
        std::snprintf(buf, sizeof(buf), "%s Write 拒绝", prefix);
        Check(rejected(db.Write(batch)), buf);
        std::snprintf(buf, sizeof(buf), "%s Write(WriteOptions) 拒绝", prefix);
        Check(rejected(db.Write(batch, lsm::WriteOptions{})), buf);
        std::snprintf(buf, sizeof(buf), "%s Flush 拒绝", prefix);
        Check(rejected(db.Flush()), buf);
        std::snprintf(buf, sizeof(buf), "%s Compact 拒绝", prefix);
        Check(rejected(db.Compact()), buf);
    }

    // 功能: 尝试只读打开；返回是否成功（拒开=抛异常）。
    bool TryOpenReadOnly(const fs::path& dir) {
        try {
            auto db = lsm::DB::OpenReadOnly(OptFor(dir));
            return true;
        } catch (const std::exception&) {
            return false;
        }
    }

    // ------------------------------------------------------------------------
    // case1: 只读基本语义——可读、拒写、零改动、关闭后读写重开无损。
    // ------------------------------------------------------------------------
    void Case1() {
        Step("case1: 只读基本语义");
        const fs::path dir = Root() / "case1";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 200);

        const DirSnapshot before = Snapshot(dir);
        {
            auto ro = lsm::DB::OpenReadOnly(OptFor(dir));
            CheckKeys(*ro, 200, "case1 只读全键可读");
            std::string got;
            Check(ro->Get("absent-key", &got).IsNotFound(), "case1 缺失键 NotFound");
            CheckWritesRejected(*ro, "case1");
            const auto stats = ro->GetStats();
            Check(!stats.level_files.empty(), "case1 GetStats 可用（层布局非空）");
        }
        Check(Snapshot(dir) == before, "case1 只读开/关全程目录字节不变");

        // 只读析构不做 final flush/compact，不影响后续读写打开与续写。
        {
            lsm::DB db(OptFor(dir));
            CheckKeys(db, 200, "case1 读写重开原数据无损");
            Check(db.Put(Key(200), Val(200)).ok(), "case1 读写重开可续写");
            Check(db.Flush().ok(), "case1 续写 Flush 成功");
        }
        {
            auto ro = lsm::DB::OpenReadOnly(OptFor(dir));
            CheckKeys(*ro, 201, "case1 再次只读可见续写数据");
        }
    }

    // ------------------------------------------------------------------------
    // case2: 与读写实例并存——未刷盘 WAL 数据对只读可见，互不干扰。
    // ------------------------------------------------------------------------
    void Case2() {
        Step("case2: 与读写实例并存");
        const fs::path dir = Root() / "case2";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 100);   // 前 100 键已固化进 SST

        auto writer = std::make_unique<lsm::DB>(OptFor(dir));
        // 追加 50 键不 Flush：数据只在写者 memtable 与 WAL 中。
        for (int i = 100; i < 150; ++i)
            Check(writer->Put(Key(i), Val(i)).ok(), "case2 写者追加写入");

        const DirSnapshot before = Snapshot(dir);
        {
            // 写者持有 LOCK 与进程内登记，只读打开必须不受二者阻挡。
            auto ro = lsm::DB::OpenReadOnly(OptFor(dir));
            CheckKeys(*ro, 100, "case2 只读可见 SST 数据");
            CheckKeyRange(*ro, 100, 150, "case2 只读可见未刷盘 WAL 数据");
            CheckWritesRejected(*ro, "case2");
        }
        Check(Snapshot(dir) == before, "case2 只读开/关不改目录（写者静默期）");

        // 只读关闭后写者继续正常工作。
        Check(writer->Put(Key(150), Val(150)).ok(), "case2 只读关闭后写者可续写");
        Check(writer->Flush().ok(), "case2 写者 Flush 成功");
        writer.reset();   // 正常析构（final flush/compact）

        lsm::DB db(OptFor(dir));
        CheckKeys(db, 151, "case2 重开全部数据无损");
    }

    // ------------------------------------------------------------------------
    // case3: 不存在目录 / 空目录拒开，且不创建任何文件。
    // ------------------------------------------------------------------------
    void Case3() {
        Step("case3: 不存在/空目录拒开");
        const fs::path missing = Root() / "case3_missing";
        fs::remove_all(missing);
        Check(!TryOpenReadOnly(missing), "case3 不存在目录只读拒开");
        Check(!fs::exists(missing), "case3 拒开后目录未被创建");

        const fs::path empty = Root() / "case3_empty";
        fs::remove_all(empty);
        fs::create_directories(empty);
        Check(!TryOpenReadOnly(empty), "case3 空目录只读拒开");
        Check(fs::is_empty(empty), "case3 拒开后空目录仍为空（零文件落地）");
    }

    // ------------------------------------------------------------------------
    // case4: MANIFEST 尾部半写 + kTruncateTail——只读永不修复，拒开且零改动。
    // ------------------------------------------------------------------------
    void Case4() {
        Step("case4: MANIFEST 尾部半写只读拒开");
        const fs::path dir = Root() / "case4";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 50);

        // 读 CURRENT 定位 MANIFEST，追加 2 字节构造尾部半写。
        std::string name = ReadBytes(dir / "CURRENT");
        while (!name.empty() && (name.back() == '\n' || name.back() == '\r'))
            name.pop_back();
        const fs::path manifest = dir / name;
        AppendBytes(manifest, std::string("\x01\x02", 2));

        const DirSnapshot before = Snapshot(dir);
        // 即使配置允许修复（kTruncateTail），只读打开也必须拒开——修复要写文件。
        try {
            lsm::Options opt = OptFor(dir);
            opt.manifest_recovery_mode = lsm::ManifestRecoveryMode::kTruncateTail;
            auto ro = lsm::DB::OpenReadOnly(opt);
            Check(false, "case4 尾部半写只读应拒开（却打开了）");
        } catch (const std::exception&) {
            Check(true, "case4 尾部半写只读拒开");
        }
        Check(Snapshot(dir) == before, "case4 拒开后目录字节不变（无备份/无截断）");
        Check(!fs::exists(manifest.generic_string() + ".corrupt-bak"),
            "case4 未产生 .corrupt-bak 备份");
    }

    // ------------------------------------------------------------------------
    // case5: WAL 尾部垃圾（tolerate）——只读打开前缀可见，文件不截断。
    // ------------------------------------------------------------------------
    void Case5() {
        Step("case5: WAL 尾部垃圾只读不截断");
        const fs::path dir = Root() / "case5";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 30);   // 前 30 键进 SST

        // 故意不析构写者（模拟掉电）：后 20 键只存在于 WAL，未固化。
        // 该目录此后只做只读打开，不再读写重开（LOCK 仍被泄漏实例持有）。
        auto* crashed = new lsm::DB(OptFor(dir));
        for (int i = 30; i < 50; ++i)
            Check(crashed->Put(Key(i), Val(i)).ok(), "case5 写者写入未刷盘数据");

        // 定位活动 WAL（WAL-<代际>.log 或旧版 wal.log），追加垃圾尾部。
        fs::path wal_path;
        for (const auto& entry : fs::directory_iterator(dir)) {
            const std::string fname = entry.path().filename().generic_string();
            if (fname == "wal.log" ||
                (fname.rfind("WAL-", 0) == 0 &&
                 fname.size() > 4 && fname.substr(fname.size() - 4) == ".log"))
                wal_path = entry.path();   // 多代际时取字典序最后一个（最新）
        }
        Check(!wal_path.empty(), "case5 找到活动 WAL 文件");
        AppendBytes(wal_path, std::string("\xDE\xAD\xBE\xEF\x00", 5));

        const DirSnapshot before = Snapshot(dir);
        {
            auto ro = lsm::DB::OpenReadOnly(OptFor(dir));   // 默认 tolerate
            CheckKeys(*ro, 30, "case5 只读可见 SST 数据");
            CheckKeyRange(*ro, 30, 50, "case5 只读可见 WAL 完整前缀");
        }
        Check(Snapshot(dir) == before, "case5 只读打开不截断 WAL（目录字节不变）");
        // 泄漏的 crashed 实例随进程退出回收；此处不 delete（保留掉电现场）。
    }

    // ------------------------------------------------------------------------
    // case6: 多只读实例并存 + 与读写实例共存。
    // ------------------------------------------------------------------------
    void Case6() {
        Step("case6: 多只读实例并存");
        const fs::path dir = Root() / "case6";
        fs::remove_all(dir);
        MakeFlushedDb(dir, 80);

        auto writer = std::make_unique<lsm::DB>(OptFor(dir));
        auto ro1 = lsm::DB::OpenReadOnly(OptFor(dir));
        auto ro2 = lsm::DB::OpenReadOnly(OptFor(dir));
        auto ro3 = lsm::DB::OpenReadOnly(OptFor(dir));
        CheckKeys(*ro1, 80, "case6 只读实例1 可读");
        CheckKeys(*ro2, 80, "case6 只读实例2 可读");
        CheckKeys(*ro3, 80, "case6 只读实例3 可读");
        CheckKeys(*writer, 80, "case6 读写实例不受只读影响");

        // 写者续写并固化；只读实例是打开时刻的快照，旧实例仍读旧视图。
        Check(writer->Put(Key(80), Val(80)).ok(), "case6 写者续写");
        Check(writer->Flush().ok(), "case6 写者 Flush");
        CheckKeys(*ro1, 80, "case6 旧只读快照仍可读");
        ro1.reset();
        ro2.reset();
        ro3.reset();
        writer.reset();

        auto ro_new = lsm::DB::OpenReadOnly(OptFor(dir));
        CheckKeys(*ro_new, 81, "case6 新只读实例可见续写数据");
    }

}  // namespace

int main(int argc, char** argv) {
    const int only = (argc > 1) ? std::atoi(argv[1]) : 0;
    struct CaseEntry { int id; void (*fn)(); };
    const CaseEntry cases[] = {
        {1, Case1}, {2, Case2}, {3, Case3},
        {4, Case4}, {5, Case5}, {6, Case6},
    };
    for (const auto& c : cases) {
        if (only == 0 || only == c.id) c.fn();
    }
    if (g_failures == 0) {
        std::printf("[  PASS ] read_only tests: all checks OK\n");
        return 0;
    }
    std::printf("[  FAIL ] read_only tests: %d check(s) failed\n", g_failures);
    return 1;
}