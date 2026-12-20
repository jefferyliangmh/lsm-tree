// 读路径回归：宽 DeleteRange 与 meta 范围分离之后，点查/迭代器/Seek/重开
// 必须与参考模型一致。覆盖 flush 后（L0）与 compact 后（不相交层拼接游标）。
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <string>
#include <vector>

#include "lsm/db.h"
#include "lsm/merge_operator.h"
#include "lsm/options.h"
#include "lsm/sstable.h"

namespace fs = std::filesystem;

static int g_failures = 0;
#define CHECK(c, what) do { \
    if (c) std::printf("[  OK  ] %s\n", what); \
    else { std::printf("[ FAIL ] %s\n", what); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

static std::string Key(int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%06d", i);
    return buf;
}

static void ExpectGet(lsm::DB& db, const std::string& key, bool present,
    const std::string& value, const char* what) {
    std::string got;
    lsm::Status st = db.Get(key, &got);
    if (present) {
        CHECK(st.ok() && got == value, what);
    } else {
        CHECK(st.IsNotFound(), what);
    }
}

static void ExpectScan(lsm::DB& db, const std::map<std::string, std::string>& model,
    const char* what) {
    auto it = db.NewIterator();
    it->SeekToFirst();
    std::map<std::string, std::string> got;
    while (it->Valid()) {
        got.emplace(std::string(it->Key().data(), it->Key().size()),
            std::string(it->Value().data(), it->Value().size()));
        it->Next();
    }
    CHECK(it->status().ok() && got == model, what);
}

static void ExpectSeekAgrees(lsm::DB& db, const std::map<std::string, std::string>& model,
    const char* what) {
    if (model.empty()) return;
    const std::string target = std::next(model.begin(), model.size() / 2)->first;
    auto it = db.NewIterator();
    it->Seek(target);
    auto expect = model.lower_bound(target);
    bool ok = it->status().ok();
    size_t n = 0;
    while (ok && it->Valid() && expect != model.end()) {
        const std::string k(it->Key().data(), it->Key().size());
        const std::string v(it->Value().data(), it->Value().size());
        if (k != expect->first || v != expect->second) { ok = false; break; }
        it->Next();
        ++expect;
        ++n;
    }
    ok = ok && !it->Valid() && expect == model.end() && n == static_cast<size_t>(
        std::distance(model.lower_bound(target), model.end()));
    CHECK(ok, what);
}

// 归并预读窗口必须和逐块读看到同一条记录序列，Seek 之后也一样。
// 窗口里的坏块要等到真正读到那一块才报 CRC，不能在第一次预读时把整表判坏。
static void TestCompactionReadaheadMatchesBlockReads() {
    const fs::path dir = fs::temp_directory_path() / "lsm_readahead_scan";
    fs::remove_all(dir);
    lsm::Options opt;
    opt.db_path = dir.string();
    opt.memtable_entries = 100000;
    opt.block_size = 128;
    opt.level0_trigger = 100;
    opt.max_bytes_for_level_base = 1ull << 30;
    {
        lsm::DB db(opt);
        int bad_puts = 0;
        for (int i = 0; i < 2000; ++i)
            if (!db.Put(Key(i), "v" + std::to_string(i)).ok()) ++bad_puts;
        CHECK(bad_puts == 0, "readahead puts");
        CHECK(db.Flush().ok(), "readahead flush");
    }
    std::string sst;
    for (const auto& ent : fs::directory_iterator(dir)) {
        if (ent.path().extension() == ".sst") sst = ent.path().string();
    }
    CHECK(!sst.empty(), "readahead sst exists");
    if (sst.empty()) return;
    auto reader = lsm::TableReader::Open(sst, nullptr, false, false);
    CHECK(reader != nullptr, "readahead open");
    if (!reader) return;

    auto collect = [](lsm::TableReader::Iterator& it) {
        std::vector<std::pair<std::string, std::string>> rows;
        while (it.Valid()) {
            rows.emplace_back(std::string(it.Key().data(), it.Key().size()),
                std::string(it.Value().data(), it.Value().size()));
            it.Next();
        }
        return rows;
    };
    lsm::TableReader::Iterator plain(reader.get());
    lsm::TableReader::Iterator wide(reader.get(), 1024 * 1024);
    lsm::TableReader::Iterator tiny(reader.get(), 1);
    auto a = collect(plain);
    auto b = collect(wide);
    auto c = collect(tiny);
    CHECK(plain.status().ok() && wide.status().ok() && tiny.status().ok() &&
        a.size() == 2000 && a == b && a == c, "预读扫描与逐块读一致");

    const std::string mid = Key(1000);
    lsm::TableReader::Iterator seek_plain(reader.get());
    lsm::TableReader::Iterator seek_wide(reader.get(), 1024 * 1024);
    seek_plain.Seek(lsm::Slice(mid));
    seek_wide.Seek(lsm::Slice(mid));
    auto sa = collect(seek_plain);
    auto sb = collect(seek_wide);
    CHECK(seek_plain.status().ok() && seek_wide.status().ok() &&
        !sa.empty() && sa == sb, "预读 Seek 之后与逐块读一致");

    const auto sz = fs::file_size(sst);
    {
        std::fstream file(sst, std::ios::binary | std::ios::in | std::ios::out);
        file.seekg(static_cast<std::streamoff>(sz / 2));
        char byte = 0;
        file.read(&byte, 1);
        byte ^= 0x5a;
        file.seekp(static_cast<std::streamoff>(sz / 2));
        file.write(&byte, 1);
    }
    auto damaged = lsm::TableReader::Open(sst, nullptr, false, false);
    CHECK(damaged != nullptr, "damaged sst still opens");
    if (!damaged) return;
    lsm::TableReader::Iterator bad(damaged.get(), 1024 * 1024);
    size_t seen = 0;
    while (bad.Valid()) {
        ++seen;
        bad.Next();
    }
    CHECK(seen > 0 && bad.status().IsCorruption(), "预读窗口里的坏块在读到时才报 CRC");
    fs::remove_all(dir);
}

int main() {
    try {
        TestCompactionReadaheadMatchesBlockReads();
        const fs::path root = fs::temp_directory_path() / "lsm_read_path_test";
        fs::remove_all(root);
        fs::create_directories(root);

        lsm::Options opt;
        opt.db_path = (root / "db").string();
        opt.level0_trigger = 1;
        opt.max_file_size = 4096;
        {
            lsm::DB db(opt);
            const std::string val(48, 'v');
            std::map<std::string, std::string> model;
            int puts_ok = 0;
            for (int i = 0; i < 400; ++i) {
                if (db.Put(Key(i), val + std::to_string(i)).ok()) ++puts_ok;
                model[Key(i)] = val + std::to_string(i);
            }
            CHECK(puts_ok == 400, "400 puts");
            CHECK(db.Flush().ok() && db.Compact().ok(), "flush+compact base");

            // 宽 DeleteRange 先留在 memtable，再 flush 成 L0 meta，再 compact 进层。
            const std::string begin = Key(120);
            const std::string end = Key(280);
            CHECK(db.DeleteRange(begin, end).ok(), "delete range");
            for (int i = 120; i < 280; ++i) model.erase(Key(i));
            // 删除区间内再写一个更新的值，必须盖过 tombstone。
            CHECK(db.Put(Key(150), "revived").ok(), "put over tombstone");
            model[Key(150)] = "revived";
            // 高位字节键：排序必须按无符号字节，不能按 signed char。
            const std::string hi = std::string("\xff\x01", 2);
            CHECK(db.Put(hi, "high").ok(), "put high-byte key");
            model[hi] = "high";

            ExpectGet(db, Key(10), true, model[Key(10)], "memtable 阶段存活键");
            ExpectGet(db, Key(130), false, "", "memtable 阶段被范围删除");
            ExpectGet(db, Key(150), true, "revived", "memtable 阶段 tombstone 之后的 Put");
            ExpectScan(db, model, "memtable 阶段全量迭代与模型一致");

            CHECK(db.Flush().ok(), "flush range tombstone");
            ExpectGet(db, Key(130), false, "", "flush 后范围删除仍不可见");
            ExpectGet(db, Key(150), true, "revived", "flush 后复活键可见");
            ExpectGet(db, "zzz-miss", false, "", "flush 后未命中");
            ExpectScan(db, model, "flush 后迭代与模型一致");
            ExpectSeekAgrees(db, model, "flush 后 Seek 与全序一致");

            std::vector<std::string> batch = {Key(10), Key(130), Key(150), hi, "zzz-miss"};
            auto mg = db.MultiGet(batch);
            CHECK(mg.size() == batch.size() && mg[0].first.ok() && mg[0].second == model[Key(10)]
                && mg[1].first.IsNotFound() && mg[2].first.ok() && mg[2].second == "revived"
                && mg[3].first.ok() && mg[3].second == "high" && mg[4].first.IsNotFound(),
                "MultiGet 与点查一致");

            CHECK(db.Compact().ok(), "compact range tombstone");
            ExpectGet(db, Key(130), false, "", "compact 后范围删除仍不可见");
            ExpectGet(db, Key(0), true, model[Key(0)], "compact 后首键");
            ExpectGet(db, Key(399), true, model[Key(399)], "compact 后尾键");
            ExpectGet(db, Key(150), true, "revived", "compact 后复活键");
            ExpectGet(db, hi, true, "high", "compact 后高位键");
            ExpectScan(db, model, "compact 后迭代与模型一致");
            ExpectSeekAgrees(db, model, "compact 后 Seek 与全序一致");

            auto snap = db.GetSnapshot();
            CHECK(db.DeleteRange(Key(0), Key(20)).ok(), "delete after snapshot");
            std::string got;
            CHECK(db.Get(Key(5), &got, snap.get()).ok() && got == model[Key(5)],
                "快照仍看见被后续范围删除的键");
            CHECK(db.Get(Key(5), &got).IsNotFound(), "隐式读看见新的范围删除");
            auto sit = db.NewIterator(snap.get());
            sit->Seek(Key(5));
            CHECK(sit->Valid() && std::string(sit->Key().data(), sit->Key().size()) == Key(5),
                "快照迭代器 Seek 不受后续 DeleteRange 影响");
        }
        {
            lsm::DB db(opt);
            std::string got;
            CHECK(db.Get(Key(130), &got).IsNotFound(), "重开后范围删除仍在");
            CHECK(db.Get(Key(150), &got).ok() && got == "revived", "重开后复活键");
            CHECK(db.Get(Key(10), &got).IsNotFound(), "重开后快照之后的范围删除已持久");
            const std::string hi = std::string("\xff\x01", 2);
            CHECK(db.Get(hi, &got).ok() && got == "high", "重开后高位键");
        }

        // Merge：纯 operand 键不能因为数据区间不含该键而漏读。
        {
            fs::remove_all(root / "merge");
            lsm::Options mopt = opt;
            mopt.db_path = (root / "merge").string();
            lsm::DB db(mopt);
            db.SetMergeOperator(std::make_shared<lsm::StringAppendOperator>());
            CHECK(db.Put("a", "A").ok() && db.Merge("m-only", "x").ok() && db.Merge("m-only", "y").ok(),
                "merge writes");
            CHECK(db.Flush().ok() && db.Compact().ok(), "merge flush compact");
            std::string got;
            CHECK(db.Get("m-only", &got).ok() && got == "xy", "纯 merge 键 compact 后可见");
            CHECK(db.Get("a", &got).ok() && got == "A", "merge 库数据键仍在");
            auto it = db.NewIterator();
            it->SeekToFirst();
            std::vector<std::string> keys;
            while (it->Valid()) {
                keys.emplace_back(it->Key().data(), it->Key().size());
                it->Next();
            }
            CHECK(it->status().ok() && keys.size() == 2 && keys[0] == "a" && keys[1] == "m-only",
                "迭代器输出纯 merge 键且有序");
        }

        // 空 user key 是合法键。端点本身为空时，范围并集不能被当成「尚未设置」。
        {
            fs::remove_all(root / "empty");
            lsm::Options eopt = opt;
            eopt.db_path = (root / "empty").string();
            eopt.max_file_size = 2048;
            lsm::DB db(eopt);
            const std::string empty_key;
            CHECK(db.Put(empty_key, "E").ok(), "put empty key");
            CHECK(db.Put("a", "A").ok() && db.Put("m", "M").ok() && db.Put("z", "Z").ok(),
                "put neighbors");
            CHECK(db.Flush().ok() && db.Compact().ok(), "flush data before empty-key tombstone");
            CHECK(db.DeleteRange(empty_key, "m").ok(), "delete range [\"\", \"m\")");
            CHECK(db.Flush().ok() && db.Compact().ok(), "flush empty-key tombstone");
            std::string got;
            CHECK(db.Get(empty_key, &got).IsNotFound(), "空键被范围删除");
            CHECK(db.Get("a", &got).IsNotFound(), "空键区间内的键被删除");
            CHECK(db.Get("m", &got).ok() && got == "M", "半开上界 m 仍可见");
            CHECK(db.Get("z", &got).ok() && got == "Z", "区间外的键仍可见");
            auto it = db.NewIterator();
            it->SeekToFirst();
            std::vector<std::string> keys;
            while (it->Valid()) {
                keys.emplace_back(it->Key().data(), it->Key().size());
                it->Next();
            }
            CHECK(it->status().ok() && keys.size() == 2 && keys[0] == "m" && keys[1] == "z",
                "空键 tombstone 之后迭代器不含被删键");
        }

        if (g_failures) {
            std::printf("read_path: %d failure(s)\n", g_failures);
            return 1;
        }
        std::printf("read_path: ALL PASSED\n");
        return 0;
    } catch (const std::exception& ex) {
        std::printf("[ FAIL ] exception: %s\n", ex.what());
        return 1;
    }
}
