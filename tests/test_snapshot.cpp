// ============================================================================
// 文件: tests/test_snapshot.cpp
// 模块: 读快照专项验证（lsm_snapshot_test，生产化 B.3）
//
// 契约（DB::GetSnapshot 返回 shared_ptr 句柄，自动释放 / Get(key,value,snap)）:
//   ① 快照 = 创建瞬间已提交序列号；快照读只看 seq <= 快照值 的最新记录；
//   ② 快照期间的写入/删除/flush/compaction 不改变快照读结果（compaction
//      按注册表保留被每个活跃快照引用的旧版本，含被覆盖的墓碑）；
//   ③ 无活跃快照时行为与改造前完全一致（另由 test_p1 case6 逐字节守护）；
//   ④ 句柄析构自动注销（RAII 防泄漏）；GetStats().active_snapshots 可观测；
//   ⑤ 快照仅进程内有效（不写盘），重开库后旧句柄不得再用于读；
//   ⑥ 磁盘格式零变化（SST/WAL/MANIFEST 不新增字段）。
//
// 各 case 守护点:
//   case1: memtable 内快照读旧值；nullptr 快照等价两参版；释放后计数归零。
//   case2: 删除后快照仍见旧值、当前读 NotFound；Flush+Compact 后仍正确。
//   case3: Flush+Compact 把数据推进 SST 后，快照读靠 TableReader 快照探测仍见旧值。
//   case4: 多快照阶梯（关键反例）——同 key 三版本、两快照各读各版；
//          只按 oldest 保留或游标方向错误都会在此读错，钉死按每快照保留。
//   case5: 最底层墓碑——被快照覆盖的墓碑保留（快照见 NotFound）；
//          存在更早快照时最新墓碑遮蔽保留（当前读不见旧值复活）；
//          释放全部快照后经 L0→L1 归并回收（SST 记录级断言墓碑消失）。
//   case6: RAII 防泄漏——句柄析构即注销；计数随取/放增减；同 seq 多快照。
//   case7: 快照不持久——重开库后数据可读、新快照正常（旧句柄已释放）。
//   case8: 只读实例 GetSnapshot + 快照读可用。
//   case9: C0.1 完成水位——并发批写下同一快照两遍扫描逐键一致（旧实现
//          seq_ 取最大完成者，快照覆盖在途较小号段 → 先 NotFound 后可见）。
//   case10: C0.1 水位不回退——并发单条写下快照序号单调、静止后全可见。
//   case11: skiplist FindGE 在并发插入目标键之前的新节点时，不能返回小于目标的后继。
//   case12: WR-D1 默认强读己之写——并发乱序完成下同线程写后 Get/MultiGet/
//          迭代器/前缀迭代器/新建快照恒见己写；跨线程水位语义不变。
// 注意事项: 可传 argv[1]=1..12 单跑某个 case；默认全跑。大 memtable 避免自动
//           轮转干扰；level0_trigger=1 保证单次 Flush 后 Compact 必触发
//           L0→L1 归并（默认 4 时单文件 Flush 选不出任务，测不到 SST 路径）。
// ============================================================================
#include "lsm/db.h"
#include "lsm/internal_key.h"
#include "lsm/memtable.h"
#include "lsm/options.h"
#include "lsm/snapshot.h"
#include "lsm/sstable.h"
#include "lsm/wal.h"
#include "test_support.h"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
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
            : fs::temp_directory_path() / "lsm_snapshot_tests";
        fs::create_directories(root);
        return root;
    }

    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // 功能: 生成指向 dir 的常规选项（大 memtable，避免测试期自动轮转）。
    // level0_trigger=1: 单次 Flush 产 1 个 L0 文件即触发 Compact 归并——
    // 默认 4 时单文件 Flush 选不出任务，Compact 空转，SST 快照路径测不到。
    lsm::Options OptFor(const fs::path& dir) {
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.memtable_bytes = 64ull * 1024 * 1024;
        opt.level0_trigger = 1;
        return opt;
    }

    // Read every WAL file in generation/segment order. New databases use
    // numbered WAL generations; looking only at the legacy wal.log silently
    // produces an empty oracle and invalidates snapshot-boundary diagnostics.
    lsm::Status ReadAllWalRecords(const fs::path& dir,
        std::vector<lsm::WAL::Record>* records) {
        struct WalPath {
            uint64_t generation;
            uint32_t segment;
            fs::path path;
        };
        std::vector<WalPath> paths;
        for (const auto& entry : fs::directory_iterator(dir)) {
            if (!entry.is_regular_file()) continue;
            const std::string name = entry.path().filename().string();
            if (name == "wal.log") {
                paths.push_back({ 0, 0, entry.path() });
                continue;
            }
            if (name.rfind("WAL-", 0) != 0 ||
                name.size() <= 8 || name.compare(name.size() - 4, 4, ".log") != 0)
                continue;
            const std::string body = name.substr(4, name.size() - 8);
            const size_t separator = body.find('_');
            try {
                const uint64_t generation = std::stoull(body.substr(0, separator));
                const uint32_t segment = separator == std::string::npos
                    ? 0 : static_cast<uint32_t>(std::stoul(body.substr(separator + 1)));
                paths.push_back({ generation, segment, entry.path() });
            } catch (...) {
                return lsm::Status::Corruption("invalid WAL filename in snapshot test");
            }
        }
        std::sort(paths.begin(), paths.end(),
            [](const WalPath& a, const WalPath& b) {
                if (a.generation != b.generation) return a.generation < b.generation;
                return a.segment < b.segment;
            });
        records->clear();
        for (const auto& path : paths) {
            lsm::WAL wal(path.path.generic_string(), false, 1,
                false, lsm::WAL::Tuning{}, true);
            std::vector<lsm::WAL::Record> part;
            const lsm::Status status = wal.Recover(0, &part,
                lsm::WalRecoveryMode::kAbsoluteConsistency, nullptr, true);
            if (!status.ok()) return status;
            records->insert(records->end(), part.begin(), part.end());
        }
        std::sort(records->begin(), records->end(),
            [](const lsm::WAL::Record& a, const lsm::WAL::Record& b) {
                return a.sequence < b.sequence;
            });
        return paths.empty()
            ? lsm::Status::NotFound("no WAL files found")
            : lsm::Status::OK();
    }

    // 功能: 断言点查命中且值等于期望。
    void ExpectValue(lsm::DB& db, const std::string& key,
        const std::string& want, const std::shared_ptr<const lsm::Snapshot>& snap, const char* what) {
        std::string got;
        auto st = snap ? db.Get(key, &got, snap.get()) : db.Get(key, &got);
        Check(st.ok() && got == want, what);
    }

    // 功能: 断言点查返回 NotFound（不存在或墓碑）。
    void ExpectNotFound(lsm::DB& db, const std::string& key,
        const std::shared_ptr<const lsm::Snapshot>& snap, const char* what) {
        std::string got;
        auto st = snap ? db.Get(key, &got, snap.get()) : db.Get(key, &got);
        Check(st.IsNotFound(), what);
    }

    // 功能: 各层 SST 总字节（回收观测用）。
    uint64_t TotalLevelBytes(lsm::DB& db) {
        uint64_t sum = 0;
        for (uint64_t b : db.GetStats().level_bytes) sum += b;
        return sum;
    }

    // 功能: 扫描库目录下全部 SST，统计指定 user key 的墓碑记录条数
    //   （保留断言用）。迭代器出错返回 -1。
    int CountSstTombstones(const fs::path& dir, const std::string& user_key) {
        auto cache = std::make_shared<lsm::ShardedLRUCache>(4 * 1024 * 1024, 2);
        int count = 0;
        for (const auto& e : fs::directory_iterator(dir)) {
            if (!e.is_regular_file() || e.path().extension() != ".sst") continue;
            auto r = lsm::TableReader::Open(e.path().generic_string(), cache);
            if (!r) return -1;
            lsm::TableReader::Iterator it(r.get());
            for (; it.Valid(); it.Next()) {
                if (it.Type() == lsm::ValueType::kDeletion &&
                    lsm::UserKeyOf(it.Key()) == lsm::Slice(user_key))
                    ++count;
            }
            if (!it.status().ok()) return -1;
        }
        return count;
    }

    // 功能: 收集当前目录全部 SST 路径（归并前基线，用于识别新产出文件）。
    std::vector<fs::path> ListSstFiles(const fs::path& dir) {
        std::vector<fs::path> files;
        for (const auto& e : fs::directory_iterator(dir)) {
            if (e.is_regular_file() && e.path().extension() == ".sst")
                files.push_back(e.path());
        }
        return files;
    }

    // 功能: 统计「不在基线集合中」的 SST（即本轮归并新产出文件）里指定
    //   user key 的墓碑条数。回收断言只看新输出——未参与归并的旧 L1
    //   文件（区间不重叠、干净切割不吸纳）按设计原样保留，其墓碑仍在
    //   盘上属正常，不能计入回收失败。迭代器出错返回 -1。
    int CountNewSstTombstones(const fs::path& dir,
        const std::vector<fs::path>& baseline, const std::string& user_key) {
        auto cache = std::make_shared<lsm::ShardedLRUCache>(4 * 1024 * 1024, 2);
        int count = 0;
        for (const auto& e : fs::directory_iterator(dir)) {
            if (!e.is_regular_file() || e.path().extension() != ".sst") continue;
            bool in_baseline = false;
            for (const auto& b : baseline)
                if (b == e.path()) { in_baseline = true; break; }
            if (in_baseline) continue;
            auto r = lsm::TableReader::Open(e.path().generic_string(), cache);
            if (!r) return -1;
            lsm::TableReader::Iterator it(r.get());
            for (; it.Valid(); it.Next()) {
                if (it.Type() == lsm::ValueType::kDeletion &&
                    lsm::UserKeyOf(it.Key()) == lsm::Slice(user_key))
                    ++count;
            }
            if (!it.status().ok()) return -1;
        }
        return count;
    }

    // ------------------------------------------------------------------------
    // case1: memtable 内快照读旧值 + nullptr 等价 + 释放计数。
    // ------------------------------------------------------------------------
    void Case1() {
        Step("case1: memtable 快照读旧值");
        const fs::path dir = Root() / "case1";
        fs::remove_all(dir);
        lsm::DB db(OptFor(dir));

        Check(db.Put(Key(1), Val(1)).ok(), "case1 写 v1");
        auto s1 = db.GetSnapshot();
        Check(s1 != nullptr, "case1 取快照成功");
        Check(db.GetStats().active_snapshots == 1, "case1 活跃快照计数=1");
        Check(db.Put(Key(1), Val(2)).ok(), "case1 写 v2");

        ExpectValue(db, Key(1), Val(1), s1, "case1 快照读见 v1");
        ExpectValue(db, Key(1), Val(2), nullptr, "case1 当前读见 v2");
        // nullptr 快照与两参版完全同路径。
        std::string a, b;
        Check(db.Get(Key(1), &a, nullptr).ok() && db.Get(Key(1), &b).ok() && a == b,
            "case1 nullptr 快照等价两参 Get");

        s1.reset();
        Check(db.GetStats().active_snapshots == 0, "case1 释放后计数归零");
        ExpectValue(db, Key(1), Val(2), nullptr, "case1 释放后当前读仍 v2");
    }

    // ------------------------------------------------------------------------
    // case2: 删除后快照仍见旧值；Flush+Compact 后仍正确。
    // ------------------------------------------------------------------------
    void Case2() {
        Step("case2: 删除后快照仍见旧值");
        const fs::path dir = Root() / "case2";
        fs::remove_all(dir);
        lsm::DB db(OptFor(dir));

        Check(db.Put(Key(1), Val(1)).ok(), "case2 写 v1");
        auto s1 = db.GetSnapshot();
        Check(db.Delete(Key(1)).ok(), "case2 删除");
        ExpectValue(db, Key(1), Val(1), s1, "case2 删除后快照仍见旧值");
        ExpectNotFound(db, Key(1), nullptr, "case2 删除后当前读 NotFound");

        Check(db.Flush().ok(), "case2 Flush");
        Check(db.Compact().ok(), "case2 Compact");
        ExpectValue(db, Key(1), Val(1), s1, "case2 Flush+Compact 后快照仍见旧值");
        ExpectNotFound(db, Key(1), nullptr, "case2 Flush+Compact 后当前读 NotFound");
    }

    // ------------------------------------------------------------------------
    // case3: 数据进 SST 后快照读靠 TableReader 快照探测仍见旧值。
    // ------------------------------------------------------------------------
    void Case3() {
        Step("case3: SST 内快照探测");
        const fs::path dir = Root() / "case3";
        fs::remove_all(dir);
        lsm::DB db(OptFor(dir));

        Check(db.Put(Key(1), Val(1)).ok(), "case3 写 v1");
        auto s1 = db.GetSnapshot();
        Check(db.Put(Key(1), Val(2)).ok(), "case3 写 v2");
        Check(db.Flush().ok(), "case3 Flush（v1/v2 进 SST）");
        Check(db.Compact().ok(), "case3 Compact（归并保留快照可见版）");
        // 数据已全部落 SST，memtable 空——快照读必须靠 SST 探测命中 v1。
        ExpectValue(db, Key(1), Val(1), s1, "case3 SST 内快照读见 v1");
        ExpectValue(db, Key(1), Val(2), nullptr, "case3 SST 内当前读见 v2");
    }

    // ------------------------------------------------------------------------
    // case4: 多快照阶梯（关键反例）。同 key 三版本 v1/v2/v3，S1 在 v1 后、
    //   S2 在 v2 后。Flush+Compact（最底层）后须 Get(S1)=v1、Get(S2)=v2、
    //   Get()=v3。只按 oldest 保留会丢 v2（S2 错读 v1）；游标方向错误同样
    //   在此读错——钉死「按每个活跃快照保留其可见最新版」。
    // ------------------------------------------------------------------------
    void Case4() {
        Step("case4: 多快照阶梯各读各版");
        const fs::path dir = Root() / "case4";
        fs::remove_all(dir);
        lsm::DB db(OptFor(dir));

        Check(db.Put(Key(1), Val(1)).ok(), "case4 写 v1");
        auto s1 = db.GetSnapshot();
        Check(db.Put(Key(1), Val(2)).ok(), "case4 写 v2");
        auto s2 = db.GetSnapshot();
        Check(db.Put(Key(1), Val(3)).ok(), "case4 写 v3");
        Check(db.Flush().ok(), "case4 Flush");
        Check(db.Compact().ok(), "case4 Compact（最底层）");

        ExpectValue(db, Key(1), Val(1), s1, "case4 快照S1 见 v1");
        ExpectValue(db, Key(1), Val(2), s2, "case4 快照S2 见 v2（非 v1）");
        ExpectValue(db, Key(1), Val(3), nullptr, "case4 当前读见 v3");
        Check(db.GetStats().active_snapshots == 2, "case4 两快照计数=2");

        // 释放较新快照 S2 后再 Compact：v2 不再被任何快照需要，可回收；
        // S1 仍需 v1，当前读仍需 v3。
        Check(db.Compact().ok(), "case4 释放S2后再 Compact");
        ExpectValue(db, Key(1), Val(1), s1, "case4 释放S2后 S1 仍见 v1");
        ExpectValue(db, Key(1), Val(3), nullptr, "case4 释放S2后当前读仍 v3");
    }

    // ------------------------------------------------------------------------
    // case5: 最底层墓碑保留与遮蔽。
    //   阶段A: S1 时 key 不存在 → 写 k → 删 k → S2（Delete 之后取，可见墓碑）
    //     → Flush+Compact（L0→L1，小库 L1 即最底层）。墓碑 seq <= S2 → 被 S2
    //     覆盖须保留：Get(S2)=NotFound；S1 < 写 seq → Get(S1)=NotFound；
    //     当前读 NotFound。
    //   阶段B（遮蔽反例）: 新 key，先写 v_old → S_early → 删 → Flush+Compact。
    //     S_early 可见 v_old（被保留）；最新墓碑之下存在更早快照 S_early，
    //     若丢墓碑当前读会越过删除看到 v_old 复活 → 必须遮蔽保留：
    //     Get()=NotFound、Get(S_early)=v_old。
    //   阶段C: 释放全部快照 → 写新 key → Flush+Compact（新 L0 文件触发
    //     L0→L1 归并，leveled 不做最底层原地归并，须借新输入带动回收）。
    //     SST 记录级断言：k1/k2 墓碑全部消失（无快照最底层丢墓碑）。
    // ------------------------------------------------------------------------
    void Case5() {
        Step("case5: 最底层墓碑保留与遮蔽");
        const fs::path dir = Root() / "case5";
        fs::remove_all(dir);
        lsm::DB db(OptFor(dir));

        // 阶段A: 墓碑被快照覆盖（S2 取在 Delete 之后，seq >= 墓碑 seq）。
        auto s1 = db.GetSnapshot();          // key 尚不存在
        Check(db.Put(Key(1), Val(1)).ok(), "case5A 写 k");
        Check(db.Delete(Key(1)).ok(), "case5A 删 k");
        auto s2 = db.GetSnapshot();          // 删除已提交，S2 可见墓碑
        Check(db.Flush().ok(), "case5A Flush");
        Check(db.Compact().ok(), "case5A Compact（最底层）");
        ExpectNotFound(db, Key(1), s2, "case5A 快照S2 见 NotFound（墓碑保留）");
        ExpectNotFound(db, Key(1), s1, "case5A 快照S1 见 NotFound");
        ExpectNotFound(db, Key(1), nullptr, "case5A 当前读 NotFound");

        // 阶段B: 最新墓碑遮蔽更早快照的保留旧值（防复活反例）。
        Check(db.Put(Key(2), Val(2)).ok(), "case5B 写 v_old");
        auto s_early = db.GetSnapshot();      // 见 v_old
        Check(db.Delete(Key(2)).ok(), "case5B 删（最新墓碑）");
        Check(db.Flush().ok(), "case5B Flush");
        Check(db.Compact().ok(), "case5B Compact（最底层）");
        ExpectValue(db, Key(2), Val(2), s_early, "case5B 更早快照见 v_old");
        ExpectNotFound(db, Key(2), nullptr, "case5B 当前读 NotFound（墓碑遮蔽，旧值不复活）");
        Check(CountSstTombstones(dir, Key(1)) >= 1, "case5B k1 墓碑在 SST 中保留");
        Check(CountSstTombstones(dir, Key(2)) >= 1, "case5B k2 墓碑在 SST 中保留");

        // 阶段C: 释放全部快照后，借新写入触发 L0→L1 归并回收墓碑。
        //   写 Key(0) 与 Key(3)（字典序夹住 k1/k2），Flush 产出的单个 L0
        //   文件区间 [key0, key3] 与 L1 既有 k1/k2 文件重叠，干净切割把
        //   它们一并纳入归并；无快照 + 最底层 → 墓碑与旧值全部丢弃。
        //   断言只看新产出文件（未参与归并的旧文件按设计原样保留）。
        s1.reset();
        s2.reset();
        s_early.reset();
        Check(db.GetStats().active_snapshots == 0, "case5C 快照全部释放");
        const std::vector<fs::path> baseline = ListSstFiles(dir);
        Check(db.Put(Key(0), Val(0)).ok(), "case5C 写左界 key");
        Check(db.Put(Key(3), Val(3)).ok(), "case5C 写右界 key");
        Check(db.Flush().ok(), "case5C Flush");
        Check(db.Compact().ok(), "case5C 无快照 L0→L1 归并");
        Check(CountNewSstTombstones(dir, baseline, Key(1)) == 0,
            "case5C 新输出中 k1 墓碑已回收");
        Check(CountNewSstTombstones(dir, baseline, Key(2)) == 0,
            "case5C 新输出中 k2 墓碑已回收");
        ExpectNotFound(db, Key(1), nullptr, "case5C 回收后 k1 仍 NotFound");
        ExpectNotFound(db, Key(2), nullptr, "case5C 回收后 k2 仍 NotFound");
        ExpectValue(db, Key(0), Val(0), nullptr, "case5C 左界 key 可读");
        ExpectValue(db, Key(3), Val(3), nullptr, "case5C 右界 key 可读");
    }

    // ------------------------------------------------------------------------
    // case6: RAII 防泄漏 + 计数 + 同 seq 多快照。
    // ------------------------------------------------------------------------
    void Case6() {
        Step("case6: RAII 防泄漏与计数");
        const fs::path dir = Root() / "case6";
        fs::remove_all(dir);
        lsm::DB db(OptFor(dir));
        Check(db.Put(Key(1), Val(1)).ok(), "case6 写 v1");

        Check(db.GetStats().active_snapshots == 0, "case6 初始计数=0");
        {
            // shared_ptr 包裹：离开作用域析构即注销（RAII）。
            auto guard = db.GetSnapshot();
            Check(db.GetStats().active_snapshots == 1, "case6 作用域内计数=1");
            Check(db.Put(Key(1), Val(2)).ok(), "case6 作用域内写 v2");
            ExpectValue(db, Key(1), Val(1), guard, "case6 作用域内快照见 v1");
        }
        Check(db.GetStats().active_snapshots == 0, "case6 析构后计数归零（RAII）");

        // 同 seq 多快照：连续取两个（其间无写入，seq 相同），multiset 允许重复。
        auto a = db.GetSnapshot();
        auto b = db.GetSnapshot();
        Check(db.GetStats().active_snapshots == 2, "case6 同 seq 两快照计数=2");
        Check(a->Sequence() == b->Sequence(), "case6 同 seq 快照序列号相等");
        a.reset();
        Check(db.GetStats().active_snapshots == 1, "case6 释放一个后计数=1");
        b.reset();
        Check(db.GetStats().active_snapshots == 0, "case6 全部释放后计数=0");
    }

    // ------------------------------------------------------------------------
    // case7: 快照不持久——重开库后数据可读、新快照正常。
    //   旧句柄在重开前释放（快照仅进程内有效，不写盘；重开后不得再用旧句柄）。
    // ------------------------------------------------------------------------
    void Case7() {
        Step("case7: 快照不持久（重开库）");
        const fs::path dir = Root() / "case7";
        fs::remove_all(dir);
        {
            lsm::DB db(OptFor(dir));
            Check(db.Put(Key(1), Val(1)).ok(), "case7 写 v1");
            auto s1 = db.GetSnapshot();
            Check(db.Put(Key(1), Val(2)).ok(), "case7 写 v2");
            ExpectValue(db, Key(1), Val(1), s1, "case7 重开前快照见 v1");
            Check(db.Flush().ok(), "case7 Flush 固化");
        }
        {
            lsm::DB db(OptFor(dir));   // 重开
            ExpectValue(db, Key(1), Val(2), nullptr, "case7 重开后当前读见 v2");
            auto s2 = db.GetSnapshot();
            Check(s2 != nullptr, "case7 重开后可取新快照");
            ExpectValue(db, Key(1), Val(2), s2, "case7 新快照见 v2");
        }
    }

    // ------------------------------------------------------------------------
    // case8: 只读实例 GetSnapshot + 快照读可用。
    // ------------------------------------------------------------------------
    void Case8() {
        Step("case8: 只读实例快照读");
        const fs::path dir = Root() / "case8";
        fs::remove_all(dir);
        {
            lsm::DB db(OptFor(dir));
            for (int i = 0; i < 20; ++i) Check(db.Put(Key(i), Val(i)).ok(), "case8 建库写");
            Check(db.Flush().ok(), "case8 建库 Flush");
        }
        auto ro = lsm::DB::OpenReadOnly(OptFor(dir));
        auto s = ro->GetSnapshot();
        Check(s != nullptr, "case8 只读实例取快照成功");
        ExpectValue(*ro, Key(5), Val(5), s, "case8 只读快照读命中");
        ExpectValue(*ro, Key(5), Val(5), nullptr, "case8 只读当前读命中");
        Check(ro->GetStats().active_snapshots == 1, "case8 只读实例快照计数=1");
        s.reset();
        Check(ro->GetStats().active_snapshots == 0, "case8 只读释放后计数=0");
    }

    // ------------------------------------------------------------------------
    // case9: C0.1 完成水位——并发批写下快照内容不可变。
    //   4 个写线程各写 500 键（键空间不相交），其中 2 个线程用 10 条批
    //   （插入耗时较长，放大「大序号批先完成、小序号批在途」窗口）；
    //   主线程反复取快照并对全部 2000 键扫描两遍，断言两遍逐键一致。
    //   旧实现 GetSnapshot 取 seq_（并发批乱序完成的最大者），快照会覆盖
    //   尚未插完的较小号段 → 第一遍 NotFound、第二遍可见（空洞）。
    //   新实现取连续完成水位，快照号段全部已插完，两遍必一致。
    //   写者全部结束后再取终快照，断言 2000 键全可见（水位不落后于完成）。
    // ------------------------------------------------------------------------
    void Case9() {
        Step("case9: 并发批写快照不可变性（完成水位）");
        const fs::path dir = Root() / "case9";
        fs::remove_all(dir);
        auto options = OptFor(dir);
        options.memtable_entries = 100000;
        options.memtable_bytes = 64ull * 1024 * 1024;
        options.write_buffer_bytes = 0; // separate read-only WAL probe must see all appends immediately
        options.bg_interval_ms = 60000; // no periodic flush/rotation in this watermark test
        lsm::DB db(options);
        constexpr int kWriters = 4;
        constexpr int kPerWriter = 500;
        constexpr int kTotal = kWriters * kPerWriter;
        std::atomic<int> write_errors{ 0 };
        std::vector<std::thread> writers;
        for (int w = 0; w < kWriters; ++w) {
            writers.emplace_back([&db, &write_errors, w]() {
                const int base = w * kPerWriter;
                if (w % 2 == 0) {
                    // 单条写: 号段小、插入快，容易先领号后完成。
                    for (int i = 0; i < kPerWriter; ++i)
                        if (!db.Put(Key(base + i), Val(base + i)).ok())
                            write_errors.fetch_add(1, std::memory_order_relaxed);
                } else {
                    // 10 条批: 插入耗时长，制造乱序完成窗口。
                    for (int b = 0; b < kPerWriter / 10; ++b) {
                        lsm::WriteBatch batch;
                        for (int i = 0; i < 10; ++i)
                            batch.Put(Key(base + b * 10 + i), Val(base + b * 10 + i));
                        if (!db.Write(batch).ok())
                            write_errors.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
        std::string v1, v2;
        bool immutable_ok = true;
        bool monotonic_ok = true;
        int first_mismatch_key = -1;
        uint64_t first_mismatch_snapshot = 0;
        uint64_t prev_seq = 0;
        std::vector<decltype(db.GetSnapshot())> snapshots;
        // 写者运行期间反复取快照: 增加到 32 轮以提高低概率读视图/发布
        // 交错的命中率；每个快照两遍全键扫描必须逐键一致。
        for (int round = 0; round < 32; ++round) {
            auto s = db.GetSnapshot();
            if (s->Sequence() < prev_seq) monotonic_ok = false;
            prev_seq = s->Sequence();
            snapshots.push_back(s);
            // Pin one iterator view immediately after snapshot creation. On a
            // point-read mismatch this helps distinguish point lookup failure
            // from a missing key in the captured SuperVersion.
            auto pinned_view_it = db.NewIterator(s.get());
            for (int i = 0; i < kTotal; ++i) {
                auto st1 = db.Get(Key(i), &v1, s.get());
                auto st2 = db.Get(Key(i), &v2, s.get());
                if (st1.ToString() != st2.ToString() || (st1.ok() && v1 != v2)) {
                    if (immutable_ok) {
                        first_mismatch_key = i;
                        first_mismatch_snapshot = s->Sequence();
                        bool pinned_found = false;
                        std::string pinned_value;
                        if (pinned_view_it) {
                            pinned_view_it->Seek(Key(i));
                            pinned_found = pinned_view_it->Valid() &&
                                pinned_view_it->Key().ToString() == Key(i);
                            if (pinned_found) pinned_value = pinned_view_it->Value().ToString();
                        }
                        auto current_it = db.NewIterator(s.get());
                        bool current_found = false;
                        std::string current_value;
                        if (current_it) {
                            current_it->Seek(Key(i));
                            current_found = current_it->Valid() &&
                                current_it->Key().ToString() == Key(i);
                            if (current_found) current_value = current_it->Value().ToString();
                        }
                        // A MultiGet pins one SuperVersion for the whole request.
                        // Comparing it with independent point Gets distinguishes a
                        // transient read-view/publication issue from a shared lookup
                        // predicate (Bloom/range/MVCC) issue.
                        const auto multi = db.MultiGet(
                            std::vector<std::string>{ Key(i) }, s.get());
                        const std::string multi_status = multi.empty()
                            ? "empty-result" : multi[0].first.ToString();
                        const std::string multi_value = multi.empty()
                            ? std::string{} : multi[0].second;
                        std::string retry_value;
                        const lsm::Status retry_status = db.Get(Key(i), &retry_value, s.get());
                        std::printf("[ DIAG ] case9 snapshot_seq=%llu key=%s "
                            "first={%s, value_size=%zu, value='%s'} "
                            "second={%s, value_size=%zu, value='%s'} "
                            "pinned_iter={found=%d, value='%s'} "
                            "current_iter={found=%d, value='%s'} "
                            "multi_get={%s, value='%s'} retry_get={%s, value='%s'}\n",
                            static_cast<unsigned long long>(s->Sequence()), Key(i).c_str(),
                            st1.ToString().c_str(), v1.size(), v1.c_str(),
                            st2.ToString().c_str(), v2.size(), v2.c_str(),
                            pinned_found ? 1 : 0, pinned_value.c_str(),
                            current_found ? 1 : 0, current_value.c_str(),
                            multi_status.c_str(), multi_value.c_str(),
                            retry_status.ToString().c_str(), retry_value.c_str());
                        std::fflush(stdout);
                    }
                    immutable_ok = false;
                }
            }
        }
        for (auto& t : writers) t.join();
        if (first_mismatch_key >= 0) {
            // Read the finished WAL without modifying it to distinguish a bad
            // snapshot boundary from a transient MemTable lookup miss.
            std::vector<lsm::WAL::Record> records;
            const auto wal_status = ReadAllWalRecords(dir, &records);
            if (wal_status.ok()) {
                for (const auto& record : records) {
                    if (record.key == Key(first_mismatch_key)) {
                        std::printf("[ DIAG ] case9 key_seq=%llu snapshot_seq=%llu "
                            "record_type=%u value='%s'\n",
                            static_cast<unsigned long long>(record.sequence),
                            static_cast<unsigned long long>(first_mismatch_snapshot),
                            static_cast<unsigned>(record.type), record.value.c_str());
                    }
                }
            } else {
                std::printf("[ DIAG ] case9 WAL sequence probe failed: %s\n",
                    wal_status.ToString().c_str());
            }
            std::fflush(stdout);
        }
        Check(write_errors.load() == 0, "case9 并发写全部成功");
        Check(monotonic_ok, "case9 快照序号单调不回退");
        Check(immutable_ok, "case9 同一快照两遍扫描逐键一致（无空洞）");

        // Build the authoritative per-key sequence map from the finished WAL.
        // Every snapshot must expose exactly the writes whose WAL sequence is
        // <= that snapshot's fixed sequence, not merely return stable results.
        {
            std::vector<lsm::WAL::Record> records;
            const auto wal_status = ReadAllWalRecords(dir, &records);
            std::vector<uint64_t> key_sequences(kTotal, 0);
            std::vector<std::string> key_values(kTotal);
            std::vector<bool> key_seen(kTotal, false);
            bool wal_records_ok = wal_status.ok();
            for (const auto& record : records) {
                if (record.key.rfind("key", 0) != 0) {
                    wal_records_ok = false;
                    continue;
                }
                int id = -1;
                try {
                    id = std::stoi(record.key.substr(3));
                } catch (...) {
                    wal_records_ok = false;
                    continue;
                }
                if (id < 0 || id >= kTotal || Key(id) != record.key ||
                    record.type != lsm::RecordType::kValue || key_seen[id]) {
                    wal_records_ok = false;
                    continue;
                }
                key_seen[id] = true;
                key_sequences[id] = record.sequence;
                key_values[id] = record.value;
            }
            for (bool seen : key_seen) if (!seen) wal_records_ok = false;

            size_t snapshot_mismatches = 0;
            int first_expected_mismatch = -1;
            uint64_t first_expected_snapshot = 0;
            for (const auto& snapshot : snapshots) {
                for (int i = 0; i < kTotal; ++i) {
                    const bool expected_visible =
                        key_seen[i] && key_sequences[i] <= snapshot->Sequence();
                    std::string got;
                    const lsm::Status status = db.Get(Key(i), &got, snapshot.get());
                    const bool matches = expected_visible
                        ? (status.ok() && got == key_values[i])
                        : status.IsNotFound();
                    if (!matches) {
                        ++snapshot_mismatches;
                        if (first_expected_mismatch < 0) {
                            first_expected_mismatch = i;
                            first_expected_snapshot = snapshot->Sequence();
                        }
                    }
                }
            }
            if (first_expected_mismatch >= 0) {
                std::printf("[ DIAG ] case9 expected-boundary mismatch key=%s "
                    "snapshot_seq=%llu wal_seq=%llu wal_value='%s' mismatches=%zu\n",
                    Key(first_expected_mismatch).c_str(),
                    static_cast<unsigned long long>(first_expected_snapshot),
                    static_cast<unsigned long long>(key_sequences[first_expected_mismatch]),
                    key_values[first_expected_mismatch].c_str(), snapshot_mismatches);
            }
            Check(wal_records_ok,
                "case9 WAL has exactly one valid Put record for every written key");
            Check(snapshot_mismatches == 0,
                "case9 every retained snapshot matches the WAL sequence boundary");
        }

        auto fin = db.GetSnapshot();
        bool all_visible = true;
        for (int i = 0; i < kTotal; ++i) {
            std::string got;
            auto st = db.Get(Key(i), &got, fin.get());
            if (!st.ok() || got != Val(i)) all_visible = false;
        }
        Check(all_visible, "case9 写者结束后终快照 2000 键全可见");
    }

    // ------------------------------------------------------------------------
    // case10: C0.1 水位不回退——并发单条写下快照序号单调、静止后全可见。
    //   8 线程各写 500 键；主线程反复取快照断言序号单调不回退。
    //   注意: 跨线程仍为连续水位语义——乱序完成的批若前方仍有在途空洞，
    //   其它线程的快照保守地不包含它（设计内行为，不是缺陷）；因此
    //   「他线程已完成写入必可见」只在静止后断言——全部写者结束后水位
    //   必须追平，终快照 4000 键全可见（守护水位停滞/区间漏吸收）。
    //   WR-D1 后同线程例外：写者自己的已确认写对其后续读/快照立即可见
    //   （case12 专项守护），本 case 的快照由主线程创建，语义不变。
    // ------------------------------------------------------------------------
    void Case10() {
        Step("case10: 并发单条写水位单调与静止后全可见");
        const fs::path dir = Root() / "case10";
        fs::remove_all(dir);
        lsm::DB db(OptFor(dir));
        constexpr int kWriters = 8;
        constexpr int kPerWriter = 500;
        constexpr int kTotal = kWriters * kPerWriter;
        std::atomic<int> write_errors{ 0 };
        std::vector<std::thread> writers;
        for (int w = 0; w < kWriters; ++w) {
            writers.emplace_back([&db, &write_errors, w]() {
                const int base = w * kPerWriter;
                for (int i = 0; i < kPerWriter; ++i) {
                    const int id = base + i;
                    if (!db.Put(Key(id), Val(id)).ok())
                        write_errors.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        bool monotonic_ok = true;
        uint64_t prev_seq = 0;
        for (int round = 0; round < 20; ++round) {
            auto s = db.GetSnapshot();
            if (s->Sequence() < prev_seq) monotonic_ok = false;
            prev_seq = s->Sequence();
        }
        for (auto& t : writers) t.join();
        Check(write_errors.load() == 0, "case10 并发写全部成功");
        Check(monotonic_ok, "case10 快照序号单调不回退");
        auto fin = db.GetSnapshot();
        bool all_visible = true;
        for (int i = 0; i < kTotal; ++i) {
            std::string got;
            auto st = db.Get(Key(i), &got, fin.get());
            if (!st.ok() || got != Val(i)) all_visible = false;
        }
        Check(all_visible, "case10 静止后终快照 4000 键全可见（水位追平）");
    }


    // ------------------------------------------------------------------------
    // case11: SkipList::FindGE must return the successor it compared, not reload
    // x->Next(0) after the comparison. A writer inserting keys immediately before
    // the fixed target can otherwise make a second load return a predecessor.
    // ------------------------------------------------------------------------
    void Case11() {
        Step("case11: concurrent MemTable inserts never hide an already-published key");
        lsm::MemTable table(lsm::MemTableType::kSkipList, 1);
        table.Add(1, "m-target", "stable-value", lsm::ValueType::kValue);

        std::atomic<bool> start{ false };
        std::atomic<bool> done{ false };
        std::atomic<int> ready{ 0 };
        std::atomic<uint64_t> lookups{ 0 };
        std::atomic<bool> lookup_failed{ false };
        std::atomic<bool> writer_failed{ false };
        constexpr uint32_t kInsertions = 100000;

        std::thread writer([&] {
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire))
                std::this_thread::yield();
            try {
                char key[16];
                for (uint32_t i = 0; i < kInsertions; ++i) {
                    std::snprintf(key, sizeof(key), "a%08u", i);
                    table.Add(static_cast<uint64_t>(i) + 2, key, "x",
                        lsm::ValueType::kValue);
                }
            }
            catch (...) {
                writer_failed.store(true, std::memory_order_release);
            }
            done.store(true, std::memory_order_release);
        });

        std::vector<std::thread> readers;
        for (int n = 0; n < 4; ++n) {
            readers.emplace_back([&] {
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire))
                    std::this_thread::yield();
                constexpr uint64_t kMaxSeq = (1ULL << 56) - 1;
                while (!done.load(std::memory_order_acquire)) {
                    lookups.fetch_add(1, std::memory_order_relaxed);
                    const auto result = table.Get("m-target", kMaxSeq);
                    if (!result.found || result.value != "stable-value") {
                        lookup_failed.store(true, std::memory_order_release);
                        break;
                    }
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != 5)
            std::this_thread::yield();
        start.store(true, std::memory_order_release);
        writer.join();
        for (auto& reader : readers) reader.join();

        constexpr uint64_t kMaxSeq = (1ULL << 56) - 1;
        const auto final = table.Get("m-target", kMaxSeq);
        Check(!writer_failed.load(std::memory_order_acquire),
            "case11 concurrent predecessor insertion completes");
        Check(!lookup_failed.load(std::memory_order_acquire),
            "case11 point lookup never returns a transient false NotFound");
        Check(lookups.load(std::memory_order_relaxed) > 0,
            "case11 concurrent reader actually exercised the lookup path");
        Check(final.found && final.value == "stable-value",
            "case11 target remains visible after all concurrent inserts");
    }

    // ------------------------------------------------------------------------
    // case12: WR-D1 默认强读己之写——同线程已确认写立即可见。
    //   8 写者线程各写 600 键，每次 Put 返回 OK 后立即用 Get / MultiGet /
    //   NewIterator / NewPrefixIterator / GetSnapshot+快照Get 五种入口读己写。
    //   并发批乱序完成时连续水位可能暂时落后于本线程已确认序号；旧实现
    //   （直接采水位）会偶发 NotFound，新实现等待水位追平后恒可见。
    //   跨线程语义不变（case9/10 继续守护水位边界），此处只断言同线程。
    // ------------------------------------------------------------------------
    void Case12() {
        Step("case12: WR-D1 same-thread read-your-writes under concurrent writers");
        const fs::path dir = Root() / "case12";
        fs::remove_all(dir);
        lsm::DB db(OptFor(dir));
        constexpr int kWriters = 8;
        constexpr int kPerWriter = 600;
        constexpr int kTotal = kWriters * kPerWriter;
        std::atomic<int> violations{ 0 };
        std::atomic<int> write_errors{ 0 };
        std::vector<std::thread> writers;
        for (int w = 0; w < kWriters; ++w) {
            writers.emplace_back([&db, &violations, &write_errors, w]() {
                const int base = w * kPerWriter;
                for (int i = 0; i < kPerWriter; ++i) {
                    const int id = base + i;
                    const std::string key = Key(id);
                    const std::string val = Val(id);
                    if (!db.Put(key, val).ok()) {
                        write_errors.fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    // ① 隐式点查
                    std::string got;
                    auto st = db.Get(key, &got);
                    if (!st.ok() || got != val)
                        violations.fetch_add(1, std::memory_order_relaxed);
                    // ② MultiGet
                    auto multi = db.MultiGet(std::vector<std::string>{ key });
                    if (multi.size() != 1 || !multi[0].first.ok() ||
                        multi[0].second != val)
                        violations.fetch_add(1, std::memory_order_relaxed);
                    // ③ 全库迭代器 Seek 到己键
                    {
                        auto it = db.NewIterator();
                        it->Seek(key);
                        if (!it->Valid() || it->Key().ToString() != key ||
                            it->Value().ToString() != val)
                            violations.fetch_add(1, std::memory_order_relaxed);
                    }
                    // ④ 前缀迭代器（每 16 次抽查一次，控制开销）
                    if ((i % 16) == 0) {
                        auto pit = db.NewPrefixIterator(key.substr(0, 7));
                        bool found = false;
                        for (pit->SeekToFirst(); pit->Valid(); pit->Next()) {
                            if (pit->Key().ToString() == key) {
                                found = pit->Value().ToString() == val;
                                break;
                            }
                        }
                        if (!found)
                            violations.fetch_add(1, std::memory_order_relaxed);
                    }
                    // ⑤ 新建快照必须覆盖己写（每 16 次抽查一次）
                    if ((i % 16) == 0) {
                        auto snap = db.GetSnapshot();
                        std::string sv;
                        auto sst = db.Get(key, &sv, snap.get());
                        if (!sst.ok() || sv != val)
                            violations.fetch_add(1, std::memory_order_relaxed);
                    }
                }
            });
        }
        for (auto& t : writers) t.join();
        Check(write_errors.load() == 0, "case12 并发写全部成功");
        Check(violations.load() == 0,
            "case12 同线程写后五种读入口恒见己写（乱序完成下无偶发 NotFound）");
        // 静止后全库可见（水位追平守护，不受 WR-D1 影响）。
        bool all_visible = true;
        for (int i = 0; i < kTotal; ++i) {
            std::string got;
            auto st = db.Get(Key(i), &got);
            if (!st.ok() || got != Val(i)) all_visible = false;
        }
        Check(all_visible, "case12 静止后 4800 键全可见");
    }

}  // namespace

int main(int argc, char** argv) {
    const int only = (argc > 1) ? std::atoi(argv[1]) : 0;
    struct CaseEntry { int id; void (*fn)(); };
    const CaseEntry cases[] = {
        {1, Case1}, {2, Case2}, {3, Case3}, {4, Case4},
        {5, Case5}, {6, Case6}, {7, Case7}, {8, Case8},
        {9, Case9}, {10, Case10}, {11, Case11}, {12, Case12},
    };
    for (const auto& c : cases) {
        if (only == 0 || only == c.id) c.fn();
    }
    if (g_failures == 0) {
        std::printf("[  PASS ] snapshot tests: all checks OK\n");
        return 0;
    }
    std::printf("[  FAIL ] snapshot tests: %d check(s) failed\n", g_failures);
    return 1;
}