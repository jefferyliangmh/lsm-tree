// intra-L0：最新的一批 L0 文件合成一个仍留在 L0 的文件。
// 覆盖写和删除在归并之后必须仍是最后一次写入的结果。
#include "lsm/compaction.h"
#include "lsm/db.h"
#include "lsm/version_set.h"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <string>
#include <thread>

namespace {

int g_fails = 0;

void Check(bool ok, const char* msg) {
    if (ok) std::printf("[ PASS ] %s\n", msg);
    else {
        std::printf("[ FAIL ] %s\n", msg);
        ++g_fails;
    }
    std::fflush(stdout);
}

}  // namespace

int main() {
    {
        lsm::Version version;
        lsm::Options opt;
        opt.level0_trigger = 4;
        for (uint64_t number = 1; number <= 10; ++number) {
            lsm::VersionEdit::FileMeta meta;
            meta.level = 0;
            meta.file_number = number;
            meta.smallest_ikey = "a";
            meta.largest_ikey = "z";
            meta.file_size = 10;
            version.AddFile(0, meta, {});
        }
        lsm::LeveledPolicy policy;
        const auto picked = policy.PickCompaction(version, opt);
        Check(picked.size() == 1, "piled L0 picks one job");
        Check(!picked.empty() && picked[0].from_level == 0 && picked[0].to_level == 0,
            "piled L0 stays intra-L0");
        Check(!picked.empty() && picked[0].input_file_numbers.size() == 4,
            "intra-L0 takes the newest batch only");
        bool newest = !picked.empty();
        if (newest) {
            for (uint64_t number : picked[0].input_file_numbers)
                if (number < 7) newest = false;
        }
        Check(newest, "intra-L0 does not merge older files ahead of newer ones");

        lsm::Version small;
        for (uint64_t number = 1; number <= 5; ++number) {
            lsm::VersionEdit::FileMeta meta;
            meta.level = 0;
            meta.file_number = number;
            meta.smallest_ikey = "a";
            meta.largest_ikey = "z";
            meta.file_size = 10;
            small.AddFile(0, meta, {});
        }
        const auto push = policy.PickCompaction(small, opt);
        Check(push.size() == 1 && push[0].to_level == 1 &&
            push[0].input_file_numbers.size() == 5,
            "modest L0 still compacts every file into L1");
    }

    namespace fs = std::filesystem;
    const fs::path root = fs::temp_directory_path() / "lsm_intra_l0_test";
    fs::remove_all(root);
    lsm::Options opt;
    opt.db_path = (root / "db").string();
    opt.sync_wal = false;
    opt.memtable_entries = 32;
    opt.memtable_bytes = 1u << 20;
    opt.level0_trigger = 4;
    opt.block_cache_capacity = 1u << 20;
    fs::create_directories(opt.db_path);

    constexpr int kKeys = 2000;
    size_t max_l0 = 0;
    const auto start = std::chrono::steady_clock::now();
    {
        lsm::DB db(opt);
        for (int i = 0; i < kKeys; ++i) {
            const std::string key = "k" + std::to_string(i % 500);
            const lsm::Status st = (i % 17 == 0)
                ? db.Delete(key)
                : db.Put(key, "v" + std::to_string(i));
            if (!st.ok()) {
                Check(false, st.ToString().c_str());
                break;
            }
            if (i % 64 == 0) {
                const size_t l0 = db.GetStats().level_files.empty()
                    ? 0 : db.GetStats().level_files[0];
                if (l0 > max_l0) max_l0 = l0;
            }
        }
        Check(db.Flush().ok(), "flush");
        Check(db.Compact().ok(), "compact");
        const double ms = std::chrono::duration<double, std::milli>(
            std::chrono::steady_clock::now() - start).count();
        const auto stats = db.GetStats();
        const size_t l0 = stats.level_files.empty() ? 0 : stats.level_files[0];
        std::printf("write+compact %.1f ms compactions=%llu max_l0_seen=%zu l0_now=%zu\n",
            ms, static_cast<unsigned long long>(stats.compactions), max_l0, l0);
        Check(stats.compactions > 0, "compaction ran");
        int wrong = 0;
        for (int key_i = 0; key_i < 500; ++key_i) {
            int last = -1;
            bool deleted = false;
            for (int i = key_i; i < kKeys; i += 500) {
                if (i % 17 == 0) deleted = true;
                else {
                    deleted = false;
                    last = i;
                }
            }
            std::string value;
            const lsm::Status st = db.Get("k" + std::to_string(key_i), &value);
            if (deleted) {
                if (st.ok()) ++wrong;
            }
            else if (!st.ok() || value != "v" + std::to_string(last)) {
                ++wrong;
            }
        }
        Check(wrong == 0, "latest put or delete survived intra-L0");
    }
    {
        lsm::DB db(opt);
        int wrong = 0;
        for (int key_i = 0; key_i < 500; ++key_i) {
            int last = -1;
            bool deleted = false;
            for (int i = key_i; i < kKeys; i += 500) {
                if (i % 17 == 0) deleted = true;
                else {
                    deleted = false;
                    last = i;
                }
            }
            std::string value;
            const lsm::Status st = db.Get("k" + std::to_string(key_i), &value);
            if (deleted) {
                if (st.ok()) ++wrong;
            }
            else if (!st.ok() || value != "v" + std::to_string(last)) {
                ++wrong;
            }
        }
        Check(wrong == 0, "reopen sees the same values");
    }
    fs::remove_all(root);
    return g_fails == 0 ? 0 : 1;
}
