// ============================================================================
// test_value_type_semantics.cpp — ValueType/RecordType 分离与 meta block 语义守护
//
// 验证目标:
//   1. ValueType 仅含 kDeletion/kValue（internal key tag）；merge/range-delete
//      经独立 RecordType + meta block 实现，不进 internal key 序列
//   2. memtable 中只有 kValue/kDeletion，排序语义不变
//   3. WAL 编码/解码 RecordType（kValue/kDeletion/kMerge/kRangeDeletion）正确
//   4. 交织操作（Put→Delete→DeleteRange→Merge→Get）结果正确
//   5. CompareInternal 排序规则不变（user_key↑ → seq↓ → type↓）
//   6. 重启恢复后 range_tombstones_ 和 merge_operands_ 正确重建
//   7. Subcompaction 跨分段 Merge Operand 不得跨越后续分段中的 Put 被 PartialMerge
// ============================================================================
#include "lsm/db.h"
#include "lsm/merge_operator.h"
#include "lsm/internal_key.h"
#include "lsm/write_batch.h"
#include "lsm/memtable.h"
#include "lsm/wal.h"
#include "lsm/options.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>

namespace fs = std::filesystem;

static int g_failures = 0;

static void Check(bool ok, const char* what) {
    if (ok) {
        std::printf("[  OK  ] %s\n", what);
    } else {
        std::printf("[ FAIL ] %s\n", what);
        ++g_failures;
    }
    std::fflush(stdout);
}

static std::string FreshPath(const char* name) {
    return (fs::temp_directory_path() / name).generic_string();
}

// 测试 1: ValueType / RecordType 枚举值验证
void TestEnumValues() {
    std::printf("\n--- Test 1: ValueType / RecordType enum values ---\n");
    Check(static_cast<uint8_t>(lsm::ValueType::kDeletion) == 0,
        "ValueType kDeletion == 0");
    Check(static_cast<uint8_t>(lsm::ValueType::kValue) == 1,
        "ValueType kValue == 1");
    Check(static_cast<uint8_t>(lsm::RecordType::kDeletion) == 0,
        "RecordType kDeletion == 0");
    Check(static_cast<uint8_t>(lsm::RecordType::kValue) == 1,
        "RecordType kValue == 1");
    Check(static_cast<uint8_t>(lsm::RecordType::kMerge) == 2,
        "RecordType kMerge == 2");
    Check(static_cast<uint8_t>(lsm::RecordType::kRangeDeletion) == 3,
        "RecordType kRangeDeletion == 3");
}

// 测试 2: CompareInternal 排序语义不变
void TestSortSemantics() {
    std::printf("\n--- Test 2: CompareInternal sort semantics ---\n");
    const std::string user_key = "test_key";

    auto ik_val   = lsm::MakeInternalKey(user_key, 10, lsm::ValueType::kValue);
    auto ik_del   = lsm::MakeInternalKey(user_key, 10, lsm::ValueType::kDeletion);

    // type 降序: kValue(1) > kDeletion(0)
    Check(lsm::CompareInternal(lsm::Slice(ik_val), lsm::Slice(ik_del)) < 0,
        "kValue sorts before kDeletion (type desc)");

    // seq 降序: seq=20 排在 seq=10 前面
    auto ik_val_20 = lsm::MakeInternalKey(user_key, 20, lsm::ValueType::kValue);
    Check(lsm::CompareInternal(lsm::Slice(ik_val_20), lsm::Slice(ik_val)) < 0,
        "seq=20 sorts before seq=10 (seq desc)");

    // user_key 升序
    auto ik_a = lsm::MakeInternalKey("a", 1, lsm::ValueType::kValue);
    auto ik_b = lsm::MakeInternalKey("b", 1, lsm::ValueType::kValue);
    Check(lsm::CompareInternal(lsm::Slice(ik_a), lsm::Slice(ik_b)) < 0,
        "user_key 'a' sorts before 'b' (user_key asc)");
}

// 测试 3: memtable 只包含 kValue/kDeletion
void TestMemtableExclusion() {
    std::printf("\n--- Test 3: kMerge/kRangeDeletion excluded from memtable ---\n");
    lsm::MemTable mem;

    mem.Add(1, "key1", "value1", lsm::ValueType::kValue);
    mem.Add(2, "key2", "value2", lsm::ValueType::kValue);
    mem.Add(3, "key1", "", lsm::ValueType::kDeletion);

    auto r1 = mem.Get("key1", 10);
    Check(r1.found && r1.type == lsm::ValueType::kDeletion,
        "key1 latest is kDeletion (seq=3)");
    auto r2 = mem.Get("key2", 10);
    Check(r2.found && r2.type == lsm::ValueType::kValue && r2.value == "value2",
        "key2 is kValue with correct value");
}

// 测试 4: 交织操作——Put/Delete/DeleteRange/Merge + Get 验证
void TestInterleavedOperations() {
    std::printf("\n--- Test 4: interleaved Put/Delete/DeleteRange/Merge ---\n");
    fs::remove_all(FreshPath("lsm_vtype_interleave"));

    lsm::Options opt;
    opt.db_path = FreshPath("lsm_vtype_interleave");
    opt.sync_wal = false;

    lsm::DB db(opt);
    db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());

    // 1. Put key_a = "hello"
    Check(db.Put("key_a", "hello").ok(), "Put key_a=hello");
    // 2. Merge key_a += " world"
    Check(db.Merge("key_a", " world").ok(), "Merge key_a += ' world'");
    // 3. Get key_a → "hello world"
    {
        std::string val;
        Check(db.Get("key_a", &val).ok() && val == "hello world",
            "Get key_a = 'hello world'");
    }
    // 4. Put key_b, then Delete
    Check(db.Put("key_b", "val_b").ok(), "Put key_b=val_b");
    Check(db.Delete("key_b").ok(), "Delete key_b");
    {
        std::string val;
        Check(db.Get("key_b", &val).IsNotFound(),
            "Get key_b = NotFound (deleted)");
    }
    // 5. Put key_c1..c5, DeleteRange [c2, c4)
    for (int i = 1; i <= 5; ++i)
        Check(db.Put("key_c" + std::to_string(i),
            "val_c" + std::to_string(i)).ok(),
            ("Put key_c" + std::to_string(i)).c_str());
    Check(db.DeleteRange("key_c2", "key_c4").ok(), "DeleteRange [c2,c4)");
    // 6. Verify range delete semantics
    {
        std::string val;
        Check(db.Get("key_c1", &val).ok() && val == "val_c1",
            "Get key_c1 = val_c1 (before range)");
    }
    {
        std::string val;
        Check(db.Get("key_c2", &val).IsNotFound(),
            "Get key_c2 = NotFound (in range)");
    }
    {
        std::string val;
        Check(db.Get("key_c3", &val).IsNotFound(),
            "Get key_c3 = NotFound (in range)");
    }
    {
        std::string val;
        Check(db.Get("key_c4", &val).ok() && val == "val_c4",
            "Get key_c4 = val_c4 (half-open end)");
    }
    {
        std::string val;
        Check(db.Get("key_c5", &val).ok() && val == "val_c5",
            "Get key_c5 = val_c5 (after range)");
    }
    // 7. Delete key_a then Merge → " again" (no base after delete)
    Check(db.Delete("key_a").ok(), "Delete key_a");
    Check(db.Merge("key_a", " again").ok(), "Merge key_a += ' again'");
    {
        std::string val;
        Check(db.Get("key_a", &val).ok() && val == " again",
            "Get key_a = ' again' (delete then merge)");
    }

    fs::remove_all(FreshPath("lsm_vtype_interleave"));
}

// 测试 5: 重启恢复
void TestRecovery() {
    std::printf("\n--- Test 5: recovery rebuilds range_tombstones_ and merge_operands_ ---\n");
    fs::remove_all(FreshPath("lsm_vtype_recovery"));

    // 第一次打开: 写入数据
    {
        lsm::Options opt;
        opt.db_path = FreshPath("lsm_vtype_recovery");
        opt.sync_wal = false;
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());

        db.Put("persist_key", "base_value");
        db.Merge("persist_key", "_merged");
        db.Put("range_a", "val_a");
        db.Put("range_b", "val_b");
        db.Put("range_c", "val_c");
        db.DeleteRange("range_a", "range_c");
        // Flush 确保 WAL 数据持久化到 SST，重启时能恢复
        db.Flush();
    }

    // 第二次打开: 验证恢复
    {
        lsm::Options opt;
        opt.db_path = FreshPath("lsm_vtype_recovery");
        opt.sync_wal = false;
        lsm::DB db(opt);
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());

        {
            std::string val;
            Check(db.Get("range_a", &val).IsNotFound(),
                "Recovery: range_a = NotFound (range tombstone)");
        }
        {
            std::string val;
            Check(db.Get("range_b", &val).IsNotFound(),
                "Recovery: range_b = NotFound (range tombstone)");
        }
        {
            std::string val;
            Check(db.Get("range_c", &val).ok() && val == "val_c",
                "Recovery: range_c = val_c (half-open end)");
        }
        {
            std::string val;
            Check(db.Get("persist_key", &val).ok() && val == "base_value_merged",
                "Recovery: persist_key = base_value_merged (merge restored)");
        }
    }

    fs::remove_all(FreshPath("lsm_vtype_recovery"));
}

// 测试 6: compaction 后排序不变量
void TestCompactionSortInvariant() {
    std::printf("\n--- Test 6: compaction sort invariant ---\n");
    fs::remove_all(FreshPath("lsm_vtype_compaction"));

    lsm::Options opt;
    opt.db_path = FreshPath("lsm_vtype_compaction");
    opt.sync_wal = false;
    opt.memtable_entries = 100;
    opt.max_file_size = 64 * 1024;

    lsm::DB db(opt);

    // 写入 500 个 key
    for (int i = 0; i < 500; ++i) {
        db.Put("k" + std::to_string(i), "v" + std::to_string(i));
    }
    // 删除偶数 key
    for (int i = 0; i < 500; i += 2) {
        db.Delete("k" + std::to_string(i));
    }
    // Range delete [k100, k200)
    db.DeleteRange("k100", "k200");
    // Flush + compact
    db.Flush();
    db.Compact();

    int ok_count = 0, notfound_count = 0;
    for (int i = 0; i < 500; ++i) {
        std::string key = "k" + std::to_string(i);
        std::string val;
        auto st = db.Get(key, &val);
        bool expect_ok = (i % 2 == 1);
        // Range delete [k100, k200) — 字符串排序:
        // "k100" <= key < "k200" 覆盖 k100-k199, 但也覆盖 k11-k19, k1-k100 等
        // 因为 "k11" > "k100" (字典序) 且 "k11" < "k2" < "k200"
        // 所以需要检查 key 是否在 [k100, k200) 字符串区间内
        if (key >= "k100" && key < "k200") expect_ok = false;

        if (st.ok()) {
            ok_count++;
            if (!expect_ok) {
                std::printf("[ FAIL ] %s should be NotFound but got '%s'\n",
                    key.c_str(), val.c_str());
                ++g_failures;
            }
        } else if (st.IsNotFound()) {
            notfound_count++;
            if (expect_ok) {
                std::printf("[ FAIL ] %s should be OK but got NotFound\n",
                    key.c_str());
                ++g_failures;
            }
        }
    }
    std::printf("  ok_count=%d notfound_count=%d\n", ok_count, notfound_count);
    Check(ok_count > 0 && notfound_count > 0,
        "compaction preserves both alive and deleted keys");

    fs::remove_all(FreshPath("lsm_vtype_compaction"));
}


// 测试 7: Subcompaction 的 Merge Operand PartialMerge 不得跨越后续分段中的 Put。
// 输入至少 6 个 L0 SST，z 的旧/new operand 分别位于 Put(base1) 前后；
// z 被分配到后续 subcompaction 段，而全部 operand 元数据由首段承载。
void TestSubcompactionMergeOperandsRespectPutAndDeleteBarriers() {
    std::printf("\n--- Test 7: subcompaction merge operands respect Put/Delete barriers ---\n");
    const std::string db_path = FreshPath("lsm_vtype_subcompaction_merge_barrier");
    fs::remove_all(db_path);

    lsm::Options opt;
    opt.db_path = db_path;
    opt.sync_wal = false;
    opt.memtable_bytes = 64ull * 1024 * 1024;
    opt.level0_trigger = 6;
    opt.subcompaction_threads = 2;
    opt.l0_compaction_oldest_n = 0;
    opt.max_file_size = 64ull * 1024;

    {
        lsm::DB db(opt);
        const uint64_t initial_compactions = db.GetStats().compactions;
        db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());

        Check(db.Put("a", "marker-a").ok() &&
            db.Put("b2", "bbase0").ok() && db.Put("y", "ybase0").ok() && db.Put("z", "base0").ok() && db.Flush().ok(),
            "subcompaction fixture L0 file 1");
        Check(db.Put("b", "marker-b").ok() &&
            db.Merge("b2", "bold").ok() && db.Merge("y", "yold").ok() && db.Merge("z", "old").ok() && db.Flush().ok(),
            "subcompaction fixture L0 file 2");
        Check(db.Put("c", "marker-c").ok() &&
            db.Delete("b2").ok() && db.Delete("y").ok() && db.Put("z", "base1").ok() && db.Flush().ok(),
            "subcompaction fixture L0 file 3");
        Check(db.Put("d", "marker-d").ok() &&
            db.Merge("b2", "bnew").ok() && db.Merge("y", "ynew").ok() && db.Merge("z", "new").ok() && db.Flush().ok(),
            "subcompaction fixture L0 file 4");
        Check(db.Put("e", "marker-e").ok() && db.Flush().ok(),
            "subcompaction fixture L0 file 5");
        Check(db.Put("f", "marker-f").ok() && db.Flush().ok(),
            "subcompaction fixture L0 file 6");

        std::string before;
        Check(db.Get("z", &before).ok() && before == "base1new",
            "before subcompaction only operand newer than Put(base1) is applied");
        std::string before_first_segment_delete;
        Check(db.Get("b2", &before_first_segment_delete).ok() &&
            before_first_segment_delete == "bnew",
            "before subcompaction only operand newer than first-segment Delete is applied");
        std::string before_delete;
        Check(db.Get("y", &before_delete).ok() && before_delete == "ynew",
            "before subcompaction only operand newer than later-segment Delete is applied");

        const lsm::Status compacted = db.Compact();
        Check(compacted.ok(), "six-file L0 subcompaction completes");
        Check(db.GetStats().compactions > initial_compactions,
            "six-file fixture actually executes an L0 compaction/subcompaction");

        std::string after;
        const lsm::Status after_status = db.Get("z", &after);
        if (!after_status.ok() || after != "base1new")
            std::printf("[DIAG] after compaction status=%s value='%s' expected='base1new'\\n",
                after_status.ToString().c_str(), after.c_str());
        Check(after_status.ok() && after == "base1new",
            "subcompaction must not PartialMerge an operand older than a later-segment Put");
        std::string after_delete;
        const lsm::Status after_delete_status = db.Get("y", &after_delete);
        if (!after_delete_status.ok() || after_delete != "ynew")
            std::printf("[DIAG] after Delete barrier status=%s value='%s' expected='ynew'\\n",
                after_delete_status.ToString().c_str(), after_delete.c_str());
        Check(after_delete_status.ok() && after_delete == "ynew",
            "subcompaction preserves a later-segment Delete barrier");
        std::string after_first_segment_delete;
        const lsm::Status first_segment_delete_status =
            db.Get("b2", &after_first_segment_delete);
        if (!first_segment_delete_status.ok() || after_first_segment_delete != "bnew")
            std::printf("[DIAG] after first-segment Delete barrier status=%s value='%s' expected='bnew'\\n",
                first_segment_delete_status.ToString().c_str(),
                after_first_segment_delete.c_str());
        Check(first_segment_delete_status.ok() && after_first_segment_delete == "bnew",
            "subcompaction preserves a first-segment Delete barrier");

        std::string levels;
        const lsm::Status level_status = db.GetProperty("lsm.level-files", &levels);
        Check(level_status.ok() && levels.find("L1=") != std::string::npos,
            "subcompaction output is published into L1");
    }

    {
        lsm::DB reopened(opt);
        reopened.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
        std::string after_reopen;
        const lsm::Status reopen_status = reopened.Get("z", &after_reopen);
        if (!reopen_status.ok() || after_reopen != "base1new")
            std::printf("[DIAG] after reopen status=%s value='%s' expected='base1new'\\n",
                reopen_status.ToString().c_str(), after_reopen.c_str());
        Check(reopen_status.ok() && after_reopen == "base1new",
            "subcompaction merge barrier result survives reopen");
        std::string after_delete_reopen;
        const lsm::Status delete_reopen_status = reopened.Get("y", &after_delete_reopen);
        if (!delete_reopen_status.ok() || after_delete_reopen != "ynew")
            std::printf("[DIAG] after Delete barrier reopen status=%s value='%s' expected='ynew'\\n",
                delete_reopen_status.ToString().c_str(), after_delete_reopen.c_str());
        Check(delete_reopen_status.ok() && after_delete_reopen == "ynew",
            "subcompaction later-segment Delete barrier survives reopen");
        std::string first_segment_delete_reopen;
        const lsm::Status first_segment_delete_reopen_status =
            reopened.Get("b2", &first_segment_delete_reopen);
        Check(first_segment_delete_reopen_status.ok() &&
            first_segment_delete_reopen == "bnew",
            "subcompaction first-segment Delete barrier survives reopen");
    }
    fs::remove_all(db_path);
}

int main(int argc, char** argv) {
    std::printf("=== ValueType semantics tests ===\n");

    int only = argc > 1 ? std::atoi(argv[1]) : 0;

    if (only == 0 || only == 1) TestEnumValues();
    if (only == 0 || only == 2) TestSortSemantics();
    if (only == 0 || only == 3) TestMemtableExclusion();
    if (only == 0 || only == 4) TestInterleavedOperations();
    if (only == 0 || only == 5) TestRecovery();
    if (only == 0 || only == 6) TestCompactionSortInvariant();
    if (only == 0 || only == 7) TestSubcompactionMergeOperandsRespectPutAndDeleteBarriers();

    if (g_failures == 0) {
        std::printf("\n[PASS] all ValueType semantics tests\n");
        return 0;
    }
    std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
    return 1;
}
