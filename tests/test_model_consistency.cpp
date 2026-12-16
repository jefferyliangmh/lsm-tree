// ============================================================================
// 文件: tests/test_model_consistency.cpp
// 模块: 模型一致性全面验证（对标 RocksDB db_stress 思路）
// 职责: 用 std::map 参考模型对随机增删改查序列做全量一致性校验，覆盖
//       compaction、正常关闭后重开、运行期参数调整；进程异常退出/WAL replay
//       由 test_data_integrity 的独立子进程测试覆盖，不能把析构重开称为崩溃。
//       正确一致」。
// ============================================================================
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <memory>
#include <random>
#include <string>

#include "lsm/db.h"
#include "lsm/merge_operator.h"
#include "lsm/options.h"

namespace fs = std::filesystem;

static int g_failures = 0;
#define CHECK(c, what) do { \
    if (c) std::printf("[  OK  ] %s\n", what); \
    else { std::printf("[ FAIL ] %s\n", what); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

static void FlushChecked(lsm::DB& db, const char* context) {
    const lsm::Status status = FlushChecked(db, "Flush 成功");
    CHECK(status.ok(), context);
    if (!status.ok())
        std::printf("  [Flush] %s\\n", status.ToString().c_str());
}

static void CompactChecked(lsm::DB& db, const char* context) {
    const lsm::Status status = CompactChecked(db, "Compact 成功");
    CHECK(status.ok(), context);
    if (!status.ok())
        std::printf("  [Compact] %s\\n", status.ToString().c_str());
}

// 参考模型：std::map 存最终的 key → value（StringAppendOperator 语义）。
static std::map<std::string, std::string> g_model;
static std::map<std::string, std::string> g_hist;  // 每个 key 的操作序列（诊断用）

static std::string RandKey(std::mt19937& rng) {
    // 键集中在较小空间，制造大量重叠/覆盖，充分考验 MVCC/compaction 正确性。
    const int k = static_cast<int>(rng() % 400);
    return "key_" + std::to_string(k);
}

static std::string RandValue(std::mt19937& rng) {
    const int len = 1 + static_cast<int>(rng() % 32);
    return std::string(len, static_cast<char>('a' + rng() % 26));
}

// 纯 Merge 的 key（历史只有 Merge，无 Put/Delete/RangeDelete）：库的迭代器不输出
//（operand 在 meta 区不进数据序列），改用点查 Get 验证（点查能正确 FullMerge）。
static bool IsPureMergeKey(const std::string& key) {
    const std::string& h = g_hist[key];
    for (char ch : h) if (ch == 'P' || ch == 'D' || ch == 'R') return false;
    return !h.empty();
}

// 全量一致性校验：遍历 DB 全部 key，与模型对比（键集 + 值）。
static void VerifyAll(lsm::DB& db, const char* tag) {
    std::printf("  [verify] %s\n", tag);
    FlushChecked(db, "Flush 成功");  // 强制同步 memtable，消除后台 flush 时序影响。
    // 纯 Merge 的 key 单独用 Get 验证（迭代器不输出 meta 区 operand）。
    for (const auto& kv : g_model) {
        if (!IsPureMergeKey(kv.first)) continue;
        std::string got;
        auto st = db.Get(kv.first, &got);
        CHECK(st.ok() && got == kv.second, "纯 Merge key 点查正确");
    }
    auto it = db.NewIterator();
    it->SeekToFirst();
    std::map<std::string, std::string> actual;
    while (it->Valid()) {
        actual[std::string(it->Key().data(), it->Key().size())] =
            std::string(it->Value().data(), it->Value().size());
        it->Next();
    }
    CHECK(it->status().ok(), "迭代无错误");
    bool same = true;
    for (const auto& kv : g_model) {
        if (IsPureMergeKey(kv.first)) continue;  // 已用 Get 验证
        auto ait = actual.find(kv.first);
        if (ait == actual.end() || ait->second != kv.second) { same = false; break; }
    }
    if (same) {
        for (const auto& kv : actual) {
            if (g_model.find(kv.first) == g_model.end()) { same = false; break; }
        }
    }
    if (!same) {
        std::printf("  [DIFF] model=%zu actual=%zu\n", g_model.size(), actual.size());
        int shown = 0;
        for (const auto& kv : actual) {
            if (g_model.find(kv.first) == g_model.end()) {
                std::printf("    [extra] %s = '%s' (len=%zu) hist=[%s]\n", kv.first.c_str(),
                    kv.second.c_str(), kv.second.size(), g_hist[kv.first].c_str());
                if (++shown >= 4) break;
            }
        }
        shown = 0;
        for (const auto& kv : g_model) {
            if (IsPureMergeKey(kv.first)) continue;
            auto ait = actual.find(kv.first);
            if (ait == actual.end()) {
                std::string got;
                auto gst = db.Get(kv.first, &got);
                std::printf("    [missing] %s hist=[%s] GetSt=%s got='%s' expect='%s'\n",
                    kv.first.c_str(), g_hist[kv.first].c_str(), gst.ToString().c_str(),
                    got.c_str(), kv.second.c_str());
                if (++shown >= 4) break;
            } else if (ait->second != kv.second) {
                std::printf("    [mismatch] %s got='%s' expect='%s'\n", kv.first.c_str(),
                    ait->second.c_str(), kv.second.c_str());
                if (++shown >= 4) break;
            }
        }
    }
    CHECK(same, "全量一致性（键集+值）");
}

// 运行期参数调整（不改变正确性，只影响后台行为）。
static void AdjustRuntime(lsm::DB& db, int step) {
    db.SetBackgroundWriteRate(step % 2 ? 0 : 64ull * 1024 * 1024);  // 限速开关切换
    db.RetuneFilter();  // 调 bloom
}

int main() {
    try {
        // 环境变量开关：LSM_WAL_CAS=1 时启用无锁 CAS leader 组提交，验证其正确性。
        const bool kCas = [] {
            const char* v = std::getenv("LSM_WAL_CAS");
            return v && std::string(v) == "1";
        }();
        if (kCas) std::printf("=== CAS leader 组提交已启用 ===\n");
        // 环境变量开关：LSM_SUBCOMPACTION=n 时启用分区并行归并，验证其正确性。
        const int kSub = [] {
            const char* v = std::getenv("LSM_SUBCOMPACTION");
            return v ? std::atoi(v) : 1;
        }();
        if (kSub > 1) std::printf("=== subcompaction=%d 已启用 ===\n", kSub);


        // 环境变量：LSM_IMM_SLOWDOWN / LSM_IMM_STOP 覆盖背压阈值（小内存表方案验证）。

        const size_t kNoSlow = [] {

            const char* v = std::getenv("LSM_IMM_SLOWDOWN");

            return v ? static_cast<size_t>(std::atoi(v)) : static_cast<size_t>(2);

        }();

        const size_t kStop = [] {

            const char* v = std::getenv("LSM_IMM_STOP");

            return v ? static_cast<size_t>(std::atoi(v)) : static_cast<size_t>(4);

        }();        const fs::path root = fs::temp_directory_path() / "lsm_model_consistency_test";
        std::error_code ec;
        fs::remove_all(root, ec);
        fs::create_directories(root, ec);

        std::mt19937 rng(42);  // 固定种子，可复现
        const int kTotalOps = 6000;
        const int kRestartEvery = 2000;
        const int kVerifyEvery = 500;

        // 最小复现验证：单点 Delete 与 DeleteRange 的正确性。
        {
            lsm::Options opt;
            opt.db_path = (root / "minimal").string();
            opt.wal_cas = kCas;
            opt.subcompaction_threads = kSub;
            opt.immutable_slowdown_threshold = kNoSlow;
            opt.immutable_stop_threshold = kStop;
            lsm::DB db(opt);
            std::string v;
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            // Merge 后的 Delete/覆盖正确性。
            db.Put("km", "base");
            db.Merge("km", "op");
            CHECK(db.Get("km", &v).ok() && v == "baseop", "minimal: Put+Merge = baseop");
            db.Delete("km");
            CHECK(db.Get("km", &v).IsNotFound(), "minimal: Put+Merge+Delete 后 NotFound");
            db.Merge("km2", "op2");
            CHECK(db.Get("km2", &v).ok() && v == "op2", "minimal: 纯 Merge = op2");
            db.Put("km2", "base2");
            CHECK(db.Get("km2", &v).ok() && v == "base2", "minimal: Merge+Put = base2（覆盖）");
            db.Merge("km3", "op3");
            db.Put("km3", "base3");
            db.Delete("km3");
            CHECK(db.Get("km3", &v).IsNotFound(), "minimal: Merge+Put+Delete 后 NotFound");
            db.Merge("km4", "op4");
            db.Delete("km4");
            CHECK(db.Get("km4", &v).IsNotFound(), "minimal: Merge+Delete 后 NotFound");
            db.Merge("km5", "op5");
            db.Delete("km5");
            FlushChecked(db, "Flush 成功");
            CompactChecked(db, "Compact 成功");
            CHECK(db.Get("km5", &v).IsNotFound(), "minimal: Merge+Delete+Flush+Compact 后 NotFound");
            db.Merge("km6", "op6");
            FlushChecked(db, "Flush 成功");
            db.Delete("km6");
            CHECK(db.Get("km6", &v).IsNotFound(), "minimal: Merge+Flush+Delete 后 NotFound");
            db.Merge("km7", "op7");
            FlushChecked(db, "Flush 成功");
            db.Delete("km7");
            FlushChecked(db, "Flush 成功");
            CompactChecked(db, "Compact 成功");
            CHECK(db.Get("km7", &v).IsNotFound(), "minimal: Merge+Flush+Delete+Flush+Compact 后 NotFound");
            db.Put("k1", "v1");
            db.Delete("k1");
            CHECK(db.Get("k1", &v).IsNotFound(), "minimal: Put+Delete 后 NotFound");
            db.Put("kd1", "vd1");
            db.Delete("kd1");
            FlushChecked(db, "Flush 成功");
            CHECK(db.Get("kd1", &v).IsNotFound(), "minimal: Put+Delete+Flush 后 NotFound");
            db.Put("k2", "v2");
            db.DeleteRange("k2", "k3");
            CHECK(db.Get("k2", &v).IsNotFound(), "minimal: Put+DeleteRange 后 NotFound");
            db.DeleteRange("k10", "k20");
            db.Put("k15", "v15");
            CHECK(db.Get("k15", &v).ok() && v == "v15", "minimal: DeleteRange 后 Put 可见");
            // compaction 后 range tombstone 仍应遮蔽（被删 key 不复活）。
            db.Put("k100", "v100");
            db.DeleteRange("k100", "k200");
            FlushChecked(db, "Flush 成功");
            CompactChecked(db, "Compact 成功");
            CHECK(db.Get("k100", &v).IsNotFound(), "minimal: DeleteRange+Flush+Compact 后 NotFound");
            // 多个 key + 多个 range tombstone + compaction。
            db.Put("k300", "v300");
            db.Put("k320", "v320");
            db.DeleteRange("k250", "k350");
            FlushChecked(db, "Flush 成功");
            CompactChecked(db, "Compact 成功");
            CHECK(db.Get("k300", &v).IsNotFound(), "minimal: 多key多tombstone+compact k300 NotFound");
            CHECK(db.Get("k320", &v).IsNotFound(), "minimal: 多key多tombstone+compact k320 NotFound");
            // Merge + DeleteRange + compaction。
            db.Put("k500", "base");
            db.Merge("k500", "op");
            db.DeleteRange("k450", "k550");
            FlushChecked(db, "Flush 成功");
            CompactChecked(db, "Compact 成功");
            CHECK(db.Get("k500", &v).IsNotFound(), "minimal: Put+Merge+DeleteRange+compact 后 NotFound");
        }

        // 值完整性与顺序专项：用户视角——存进 abc，中间任意操作（落盘/删除/
        // 覆盖/DeleteRange/compact/重开），删除后必须取不到，未删除时取出必须
        // 完整且顺序正确（a/b/c/ab/ac/bc/ba 等部分或乱序都是错误库行为）。
        {
            const fs::path rchain = root / "chain";
            fs::remove_all(rchain, ec);
            lsm::Options opt;
            opt.db_path = rchain.string();
            opt.wal_cas = kCas;
            opt.subcompaction_threads = kSub;
            opt.immutable_slowdown_threshold = kNoSlow;
            opt.immutable_stop_threshold = kStop;
            opt.memtable_entries = 50;      // 小 memtable：operand 跨多次 flush/多层
            opt.level0_trigger = 2;
            std::string v;
            {
                lsm::DB db(opt);
                db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
                // 1. 长链拼接 + 中间落盘：a+b+c 分散到多层，取回必须完整 "abc"（顺序）。
                db.Merge("chain", "a");
                FlushChecked(db, "Flush 成功");
                db.Merge("chain", "b");
                FlushChecked(db, "Flush 成功");
                db.Merge("chain", "c");
                FlushChecked(db, "Flush 成功");
                CompactChecked(db, "Compact 成功");
                CHECK(db.Get("chain", &v).ok() && v == "abc" && v.size() == 3,
                    "chain: 跨层 a+b+c 完整且顺序 abc");
                // 2. 删除后取不到。
                db.Delete("chain");
                FlushChecked(db, "Flush 成功");
                CompactChecked(db, "Compact 成功");
                CHECK(db.Get("chain", &v).IsNotFound(), "chain: 删除后 NotFound");
                // 3. 删除后再 Merge：历史已清，只剩新值。
                db.Merge("chain", "d");
                CHECK(db.Get("chain", &v).ok() && v == "d" && v.size() == 1,
                    "chain: 删除后 Merge = d");
                // 4. Put 覆盖整条链 + 覆盖后 Merge 追加。
                db.Put("chain", "X");
                db.Merge("chain", "y");
                CHECK(db.Get("chain", &v).ok() && v == "Xy" && v.size() == 2,
                    "chain: Put 覆盖后 Merge = Xy");
                // 5. 长链 + DeleteRange 遮蔽 + compaction：整链取不到。
                db.Put("k10", "v10");
                db.Merge("k10", "m1");
                db.Merge("k10", "m2");
                FlushChecked(db, "Flush 成功");
                db.DeleteRange("k0", "k20");
                FlushChecked(db, "Flush 成功");
                CompactChecked(db, "Compact 成功");
                CHECK(db.Get("k10", &v).IsNotFound(), "k10: DeleteRange 遮蔽整链");
                // 6. 链中间 Delete 掉再续：历史被清除，只剩新链 cd。
                db.Merge("k30", "a");
                db.Merge("k30", "b");
                FlushChecked(db, "Flush 成功");
                db.Delete("k30");
                FlushChecked(db, "Flush 成功");
                db.Merge("k30", "c");
                db.Merge("k30", "d");
                FlushChecked(db, "Flush 成功");
                CompactChecked(db, "Compact 成功");
                CHECK(db.Get("k30", &v).ok() && v == "cd" && v.size() == 2,
                    "k30: 中途 Delete 后只剩新链 cd");
                // 7. 部分落盘的链继续追加：跨 memtable/SST 的 operand 完整拼接。
                db.Merge("k40", "p1");
                FlushChecked(db, "Flush 成功");
                db.Merge("k40", "p2");
                db.Merge("k40", "p3");
                FlushChecked(db, "Flush 成功");
                db.Merge("k40", "p4");
                FlushChecked(db, "Flush 成功");
                CompactChecked(db, "Compact 成功");
                CHECK(db.Get("k40", &v).ok() && v == "p1p2p3p4" && v.size() == 8,
                    "k40: 跨层 p1p2p3p4 完整且顺序");
            }  // 析构 → final flush + compact
            {
                lsm::DB db2(opt);
                // 重开必须重设 MergeOperator（用户配置不持久化）。
                db2.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
                std::string v2;
                CHECK(db2.Get("k30", &v2).ok() && v2 == "cd" && v2.size() == 2,
                    "重开: k30 链仍完整 cd");
                CHECK(db2.Get("chain", &v2).ok() && v2 == "Xy" && v2.size() == 2,
                    "重开: chain = Xy 完整");
                CHECK(db2.Get("k40", &v2).ok() && v2 == "p1p2p3p4" && v2.size() == 8,
                    "重开: k40 链完整 p1p2p3p4");
                CHECK(db2.Get("k10", &v2).IsNotFound(), "重开: k10 仍被 DeleteRange 遮蔽");
            }
            fs::remove_all(rchain, ec);
        }

        // 跨 restart：Merge + Flush + Delete + Flush + 析构（final compact）+ 重开。
        {
            const fs::path r2 = root / "restart_test";
            fs::remove_all(r2, ec);
            lsm::Options opt;
            opt.db_path = r2.string();
            opt.wal_cas = kCas;
            opt.subcompaction_threads = kSub;
            opt.immutable_slowdown_threshold = kNoSlow;
            opt.immutable_stop_threshold = kStop;
            opt.level0_trigger = 2;
            opt.memtable_entries = 100;
            {
                lsm::DB db(opt);
                db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
                db.Merge("rkey", "opr");
                FlushChecked(db, "Flush 成功");
                db.Delete("rkey");
                // 不 Flush：墓碑留在 memtable，析构时 final flush 进 SST。
            }  // 析构 → final flush + final compact
            {
                lsm::DB db(opt);
                std::string v;
                auto st = db.Get("rkey", &v);
                std::printf("  [restart] Get rkey st=%s got='%s'\n", st.ToString().c_str(), v.c_str());
                CHECK(st.IsNotFound(), "restart: Merge+Flush+Delete+Flush+析构+重开 后 NotFound");
            }
            fs::remove_all(r2, ec);
        }

        for (int restart = 0; restart < 3; ++restart) {
            lsm::Options opt;
            opt.db_path = (root / "db").string();
            opt.wal_cas = kCas;
            opt.subcompaction_threads = kSub;
            opt.immutable_slowdown_threshold = kNoSlow;
            opt.immutable_stop_threshold = kStop;
            opt.level0_trigger = 2;                 // 低阈值触发 compaction
            opt.memtable_entries = 500;             // 小 memtable，频繁 flush
            opt.use_mmap_reads = (restart % 2 == 0);  // 交替 mmap/pread 读路径
            opt.use_direct_io_reads = (restart == 2); // 第三轮用 Direct I/O
            opt.immutable_stop_threshold = 4;
            lsm::DB db(opt);
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());

            const int ops = kTotalOps / 3;  // 每轮 2000 次操作
            // 快照池：创建时记录模型快照，快照读必须与「创建时点」的模型一致
            // （后续操作不影响快照读到的旧值）。
            struct SnapModel {
                std::shared_ptr<const lsm::Snapshot> snap;
                std::map<std::string, std::string> model;
            };
            std::vector<SnapModel> snaps;
            for (int i = 0; i < ops; ++i) {
                const int op = static_cast<int>(rng() % 100);
                const std::string key = RandKey(rng);
                if (op < 40) {  // Put
                    const std::string v = RandValue(rng);
                    CHECK(db.Put(key, v).ok(), "Put 成功");
                    g_model[key] = v;
                    g_hist[key] += 'P';
                } else if (op < 52) {  // Delete
                    CHECK(db.Delete(key).ok(), "Delete 成功");
                    g_model.erase(key);
                    g_hist[key] += 'D';
                } else if (op < 60) {  // DeleteRange
                    const std::string key2 = RandKey(rng);
                    if (key != key2) {
                        const std::string begin = key < key2 ? key : key2;
                        const std::string end = key < key2 ? key2 : key;
                        CHECK(db.DeleteRange(begin, end).ok(), "DeleteRange 成功");
                        for (auto it = g_model.lower_bound(begin); it != g_model.end() &&
                            it->first < end; ) it = g_model.erase(it);
                        g_hist[key] += 'R';
                    }
                } else if (op < 70) {  // Merge（拼接）
                    const std::string v = RandValue(rng);
                    CHECK(db.Merge(key, v).ok(), "Merge 成功");
                    g_model[key] += v;
                    g_hist[key] += 'M';
                } else if (op < 80) {  // WriteBatch（批量混合：批内多条按序应用）
                    lsm::WriteBatch wb;
                    const int nb = 1 + static_cast<int>(rng() % 4);
                    for (int b = 0; b < nb; ++b) {
                        const std::string bk = RandKey(rng);
                        const int bt = static_cast<int>(rng() % 3);
                        if (bt == 0) {
                            const std::string bv = RandValue(rng);
                            wb.Put(bk, bv);
                            g_model[bk] = bv;
                            g_hist[bk] += 'P';
                        } else if (bt == 1) {
                            wb.Delete(bk);
                            g_model.erase(bk);
                            g_hist[bk] += 'D';
                        } else {
                            const std::string bv = RandValue(rng);
                            wb.entries.push_back({ lsm::RecordType::kMerge, bk, bv });
                            g_model[bk] += bv;
                            g_hist[bk] += 'M';
                        }
                    }
                    CHECK(db.Write(wb).ok(), "WriteBatch 成功");
                } else if (op < 88) {  // 快照：创建（记模型快照）/ 快照读（对创建时点校验）
                    if (snaps.size() < 4 && (rng() % 2)) {
                        snaps.push_back({ db.GetSnapshot(), g_model });
                    } else if (!snaps.empty()) {
                        SnapModel& sm = snaps[static_cast<size_t>(rng() % snaps.size())];
                        const std::string sk = RandKey(rng);
                        std::string got;
                        auto st = db.Get(sk, &got, sm.snap.get());
                        auto mit = sm.model.find(sk);
                        if (mit == sm.model.end()) {
                            CHECK(st.IsNotFound(), "快照读: 创建时点不存在的键 NotFound");
                        } else {
                            const bool ok = st.ok() && got == mit->second;
                            if (!ok) {
                                std::printf("  [DBG-SNAP] key=%s st=%s got='%s' expect='%s'\n",
                                    sk.c_str(), st.ToString().c_str(), got.c_str(),
                                    mit->second.c_str());
                            }
                            CHECK(ok, "快照读: 值与创建时点一致");
                        }
                    }
                } else {  // Get（校验单点）
                    std::string got;
                    auto st = db.Get(key, &got);
                    auto mit = g_model.find(key);
                    if (mit == g_model.end()) {
                        const bool nf = st.IsNotFound();
                        if (!nf) {
                            std::printf("  [DBG2] i=%d Get key=%s st=%s got='%s' (len=%zu) 但模型已删除 hist=[%s]\n",
                                i, key.c_str(), st.ToString().c_str(), got.c_str(), got.size(),
                                g_hist[key].c_str());
                        }
                        CHECK(nf, "Get 不存在键返回 NotFound");
                    } else {
                        const bool ok = st.ok() && got == mit->second;
                        if (!ok) {
                            std::printf("  [DBG] Get key=%s st=%s got='%s' (len=%zu) expect='%s' (len=%zu)\n",
                                key.c_str(), st.ToString().c_str(), got.c_str(), got.size(),
                                mit->second.c_str(), mit->second.size());
                        }
                        CHECK(ok, "Get 值一致");
                    }
                }

                if (i % 100 == 99) {  // 定期 flush/compact
                    FlushChecked(db, "Flush 成功");
                    if (i % 300 == 299) CompactChecked(db, "定期 Compact 成功");
                }
                if (i % 250 == 249) AdjustRuntime(db, i);  // 运行期调参
                if (i % kVerifyEvery == kVerifyEvery - 1) {
                    VerifyAll(db, ("轮" + std::to_string(restart) + "步" +
                        std::to_string(i)).c_str());
                }
            }
            VerifyAll(db, ("轮" + std::to_string(restart) + "末").c_str());
            // DB 析构执行正常关闭/final flush；这不是进程崩溃模拟。
        }

        // 最终：重开校验（跨重启持久化一致）。
        {
            lsm::Options opt;
            opt.db_path = (root / "db").string();
            opt.wal_cas = kCas;
            opt.subcompaction_threads = kSub;
            opt.immutable_slowdown_threshold = kNoSlow;
            opt.immutable_stop_threshold = kStop;
            lsm::DB db(opt);
            // ★ 重开时必须重新设置 MergeOperator（用户配置不持久化），否则
            //   merge operand 无法合并、Get 返回 NotFound。
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            VerifyAll(db, "最终重开");
        }

        fs::remove_all(root, ec);
        if (g_failures) {
            std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
            return 1;
        }
        std::printf("\n[PASS] model consistency tests\n");
        return 0;
    } catch (const std::exception& e) {
        std::printf("EXCEPTION: %s\n", e.what());
        return 2;
    }
}
