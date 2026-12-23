// ============================================================================
// 文件: benchmarks/ops_tool.cpp
// 模块: 运维命令 lsm_ops（status / watch / backup / disk / dump）
// 职责: 把已经存在的 GetStats、GetProperty、CreateCheckpoint 收成一套
//       用法和输出格式相同的命令。监控用只读打开，可与正在写的进程并存；
//       备份必须独占打开库（LOCK 被占用时直接说明原因，不去拷贝在线目录）。
//
// 用法:
//   lsm_ops status  [--db] PATH [阈值旗标] [--json]
//   lsm_ops watch   [--db] PATH [--interval SEC] [--count N] [--json]
//   lsm_ops backup  [--db] PATH [--dest] DIR [--json]
//   lsm_ops disk    [--path] PATH [--min-free-percent P] [--json]
//   lsm_ops dump    [--db] PATH [--property NAME] [--create-demo] [--json]
//   lsm_ops verify  [--db] PATH [--mode sst|recovery|readpath|full] [--json]
// 退出码见 ops_report.h。lsm_dump 是 dump 子命令的兼容入口。
// verify 默认 full。它只证明被请求的模式；不证明外部参考模型、
// 独立 MemTable 实现或 replay floor 以下的 obsolete WAL。
// ============================================================================
#include "ops_report.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <limits>
#include <thread>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <csignal>
#endif

#include "lsm/db.h"

namespace fs = std::filesystem;
using lsm::ops::Args;
using lsm::ops::DieError;
using lsm::ops::DieUsage;
using lsm::ops::Report;

namespace {

    std::atomic<bool> g_stop{ false };

#if defined(_WIN32)
    BOOL WINAPI OnConsole(DWORD) {
        g_stop.store(true);
        return TRUE;
    }
    void ArmStop() { SetConsoleCtrlHandler(OnConsole, TRUE); }
#else
    void OnSignal(int) { g_stop.store(true); }
    void ArmStop() {
        std::signal(SIGINT, OnSignal);
        std::signal(SIGTERM, OnSignal);
    }
#endif

    const char* kUsage =
        "lsm-ops — status, watch, backup, disk, dump, verify\n"
        "\n"
        "  lsm_ops status [--db] PATH [--json]\n"
        "      [--l0-max N] [--immutable-max N] [--queue-max N]\n"
        "      [--pending-max BYTES] [--stops-max N] [--snapshots-max N]\n"
        "      [--min-free-percent P]\n"
        "  lsm_ops watch  [--db] PATH [--interval SEC] [--count N] [--json] [--quiet]\n"
        "      [--stops-per-min N] [--pending-rise-samples N]  (plus status limits)\n"
        "  lsm_ops backup [--db] PATH [--dest] DIR [--json]\n"
        "  lsm_ops disk   [--path] PATH [--min-free-percent P] [--json]\n"
        "  lsm_ops dump   [--db] PATH [--property NAME] [--create-demo] [--json]\n"
        "  lsm_ops verify [--db] PATH [--mode sst|recovery|readpath|full] [--json]\n"
        "\n"
        "BYTES accepts a K/M/G suffix. --json prints one JSON object "
        "(watch prints one JSON object per sample).\n"
        "exit 0 healthy, 1 alert, 2 usage, 3 open or I/O error.\n"
        "status/watch/dump/verify open the database read-only and can run beside a writer.\n"
        "verify --mode full checks live SSTs, recovery dependencies and one pinned\n"
        "read-path cross-check. It does not prove an external reference model,\n"
        "obsolete WAL bytes, or that every read path cannot share the same bug.\n"
        "backup must be the only process holding the database (it calls CreateCheckpoint).\n";

    struct Limits {
        uint64_t l0_max = 8;             // 默认 level0_trigger(4) × 2
        uint64_t immutable_max = 8;      // 默认 stop 阈值
        uint64_t queue_max = 2;          // 默认 compaction backlog
        uint64_t pending_max = 0;        // 0 = 不按绝对值告警
        uint64_t stops_max = UINT64_MAX; // 累计值，默认不告警
        uint64_t snapshots_max = UINT64_MAX;
        double min_free_percent = 15.0;
        uint64_t stops_per_min = 100;
        uint64_t pending_rise_samples = 0;  // 0 = 按间隔折成约 5 分钟
    };

    Limits LimitsFrom(const Args& a) {
        Limits L;
        if (a.Has("l0-max")) L.l0_max = a.GetU64("l0-max", L.l0_max);
        if (a.Has("immutable-max")) L.immutable_max = a.GetU64("immutable-max", L.immutable_max);
        if (a.Has("queue-max")) L.queue_max = a.GetU64("queue-max", L.queue_max);
        if (a.Has("pending-max")) L.pending_max = a.GetU64("pending-max", 0);
        if (a.Has("stops-max")) L.stops_max = a.GetU64("stops-max", 0);
        if (a.Has("snapshots-max")) L.snapshots_max = a.GetU64("snapshots-max", 0);
        if (a.Has("min-free-percent")) {
            L.min_free_percent = std::strtod(a.Get("min-free-percent").c_str(), nullptr);
        }
        if (a.Has("stops-per-min")) L.stops_per_min = a.GetU64("stops-per-min", L.stops_per_min);
        if (a.Has("pending-rise-samples"))
            L.pending_rise_samples = a.GetU64("pending-rise-samples", 0);
        return L;
    }

    std::string NeedPath(const Args& a, const char* flag, size_t positional_index,
        const char* what) {
        if (a.Has(flag) && !a.Get(flag).empty()) return a.Get(flag);
        if (a.pos.size() > positional_index) return a.pos[positional_index];
        DieUsage(std::string("missing ") + what);
        return {};
    }

    struct Disk {
        bool ok = false;
        std::string path;
        uint64_t capacity = 0;
        uint64_t available = 0;
        double percent = 0;
        std::string error;
    };

    Disk ReadDisk(const std::string& path) {
        Disk d;
        d.path = path;
        std::error_code ec;
        fs::path p(path);
        if (!fs::exists(p, ec)) p = p.parent_path();
        const auto sp = fs::space(p, ec);
        if (ec || sp.capacity == 0) {
            d.error = ec ? ec.message() : "capacity is 0";
            return d;
        }
        d.ok = true;
        d.capacity = sp.capacity;
        d.available = sp.available;
        d.percent = 100.0 * static_cast<double>(sp.available) / static_cast<double>(sp.capacity);
        return d;
    }

    void FillDisk(Report* r, const Disk& d, double min_free) {
        r->Section("disk");
        r->Field("path", d.path);
        if (!d.ok) {
            r->Field("result", "error");
            r->Field("error", d.error);
            r->Alert("disk space unavailable: " + d.error);
            return;
        }
        r->Bytes("capacity", d.capacity);
        r->Bytes("available", d.available);
        char pct[32];
        std::snprintf(pct, sizeof(pct), "%.1f", d.percent);
        r->Field("available_pct", pct);
        if (d.percent < min_free) {
            r->Field("result", "alert");
            char buf[128];
            std::snprintf(buf, sizeof(buf),
                "disk available %.1f%% < %.1f%%", d.percent, min_free);
            r->Alert(buf);
        } else {
            r->Field("result", "ok");
        }
    }

    void FillStats(Report* r, const lsm::Stats& s, const Limits& L, bool watch_deltas,
        uint64_t delta_stops, bool delta_stops_available,
        uint64_t interval_sec, int rise_run, int rise_need) {
        r->Section("stats");
        r->Field("stats_consistency", "weakly_consistent");
        r->Field("puts", s.puts);
        r->Field("gets", s.gets);
        r->Field("flushes", s.flushes);
        r->Field("compactions", s.compactions);
        r->Bytes("user_write_bytes", s.user_write_bytes);
        r->Bytes("flush_bytes", s.flush_bytes);
        if (s.user_write_bytes != 0) {
            char wa_buf[32];
            std::snprintf(wa_buf, sizeof(wa_buf), "%.3f",
                static_cast<double>(s.compaction_output_bytes) /
                    static_cast<double>(s.user_write_bytes));
            r->Field("write_amplification", wa_buf);
        } else {
            r->Field("write_amplification", "unavailable");
        }
        r->Field("write_slowdowns", s.write_slowdowns);
        r->Field("write_stops", s.write_stops);
        if (watch_deltas) {
            r->Field("delta_stops", delta_stops_available
                ? std::to_string(delta_stops) : "unavailable");
            r->Field("delta_stops_available",
                static_cast<uint64_t>(delta_stops_available ? 1 : 0));
        }
        r->Field("memtable_entries", static_cast<uint64_t>(s.memtable_entries));
        r->Bytes("memtable_arena_bytes", s.memtable_arena_bytes);
        r->Field("immutable_memtables", static_cast<uint64_t>(s.immutable_memtables));
        r->Field("immutable_memtables_peak", static_cast<uint64_t>(s.immutable_memtables_peak));
        r->Bytes("pending_compaction_bytes", s.pending_compaction_bytes);
        r->Field("compaction_queue_depth", static_cast<uint64_t>(s.compaction_queue_depth));
        r->Field("flush_queue_depth", static_cast<uint64_t>(s.flush_queue_depth));
        const bool cache_lookup_sum_valid =
            s.block_cache_hits <= (std::numeric_limits<uint64_t>::max)() - s.block_cache_misses;
        const uint64_t lookups = cache_lookup_sum_valid
            ? s.block_cache_hits + s.block_cache_misses : 0;
        if (cache_lookup_sum_valid) r->Field("block_cache_lookups", lookups);
        else r->Field("block_cache_lookups", "unavailable");
        r->Field("block_cache_hits", s.block_cache_hits);
        r->Field("block_cache_misses", s.block_cache_misses);
        r->Field("block_reads", s.block_reads);
        if (lookups != 0) {
            char hit[32];
            std::snprintf(hit, sizeof(hit), "%.1f",
                100.0 * s.block_cache_hits / static_cast<double>(lookups));
            r->Field("block_cache_hit_pct", hit);
        } else {
            r->Field("block_cache_hit_pct", "unavailable");
        }
        r->Field("active_snapshots", static_cast<uint64_t>(s.active_snapshots));
        r->Field("memtable_type", s.memtable_type);
        r->Field("filter_kind", s.filter_kind);
        const bool filter_sum_valid =
            s.filter_false_positives <= (std::numeric_limits<uint64_t>::max)() - s.filter_rejects;
        const uint64_t filter_denom = filter_sum_valid
            ? s.filter_false_positives + s.filter_rejects : 0;
        if (filter_sum_valid && filter_denom != 0) {
            char fpr[32];
            std::snprintf(fpr, sizeof(fpr), "%.4f",
                static_cast<double>(s.filter_false_positives) / filter_denom);
            r->Field("filter_fpr", fpr);
        } else {
            r->Field("filter_fpr", "unavailable");
        }

        uint64_t l0 = s.level_files.empty() ? 0 : s.level_files[0];
        for (size_t i = 0; i < s.level_files.size(); ++i)
            r->Level(static_cast<int>(i), s.level_files[i],
                i < s.level_bytes.size() ? s.level_bytes[i] : 0);

        if (l0 > L.l0_max) {
            char buf[96];
            std::snprintf(buf, sizeof(buf), "L0 files %llu > %llu",
                (unsigned long long)l0, (unsigned long long)L.l0_max);
            r->Alert(buf);
        }
        if (s.immutable_memtables >= L.immutable_max) {
            char buf[96];
            std::snprintf(buf, sizeof(buf), "immutable memtables %zu >= %llu",
                s.immutable_memtables, (unsigned long long)L.immutable_max);
            r->Alert(buf);
        }
        if (s.compaction_queue_depth >= L.queue_max) {
            char buf[96];
            std::snprintf(buf, sizeof(buf), "compaction queue %zu >= %llu",
                s.compaction_queue_depth, (unsigned long long)L.queue_max);
            r->Alert(buf);
        }
        if (L.pending_max > 0 && s.pending_compaction_bytes > L.pending_max) {
            r->Alert("pending compaction bytes above --pending-max");
        }
        if (s.write_stops > L.stops_max) {
            r->Alert("write_stops above --stops-max");
        }
        if (s.active_snapshots > L.snapshots_max) {
            r->Alert("active snapshots above --snapshots-max");
        }
        if (watch_deltas && delta_stops_available &&
            interval_sec > 0 && L.stops_per_min > 0) {
            const uint64_t limit = std::max<uint64_t>(
                1, (L.stops_per_min * interval_sec + 59) / 60);
            if (delta_stops > limit) {
                char buf[128];
                std::snprintf(buf, sizeof(buf),
                    "write_stops +%llu in %llus (limit %llu)",
                    (unsigned long long)delta_stops,
                    (unsigned long long)interval_sec,
                    (unsigned long long)limit);
                r->Alert(buf);
            }
        }
        if (watch_deltas && rise_need > 0 && rise_run >= rise_need) {
            r->Alert("pending compaction bytes rose for " +
                std::to_string(rise_run) + " samples");
        }
    }

    std::unique_ptr<lsm::DB> OpenRo(const std::string& path) {
        lsm::Options opt;
        opt.db_path = path;
        try {
            return lsm::DB::OpenReadOnly(opt);
        } catch (const std::exception& e) {
            DieError(std::string("open read-only failed: ") + e.what());
        }
        return nullptr;
    }

    int CmdDisk(const Args& a) {
        const std::string path = NeedPath(a, "path", 1, "path");
        const Limits L = LimitsFrom(a);
        Report r("disk", a.Has("json"));
        FillDisk(&r, ReadDisk(path), L.min_free_percent);
        return r.Finish();
    }

    int CmdStatus(const Args& a) {
        const std::string db = NeedPath(a, "db", 1, "database path");
        const Limits L = LimitsFrom(a);
        auto handle = OpenRo(db);
        Report r("status", a.Has("json"));
        r.Field("db", db);
        FillStats(&r, handle->GetStats(), L, false, 0, true, 0, 0, 0);
        FillDisk(&r, ReadDisk(db), L.min_free_percent);
        return r.Finish();
    }

    int CmdWatch(const Args& a) {
        const std::string db = NeedPath(a, "db", 1, "database path");
        const Limits L = LimitsFrom(a);
        const uint64_t interval = std::max<uint64_t>(1, a.GetU64("interval", 15));
        const uint64_t count = a.GetU64("count", 0);
        const bool quiet = a.Has("quiet");
        int rise_need = static_cast<int>(L.pending_rise_samples);
        if (rise_need <= 0)
            rise_need = static_cast<int>((300 + interval - 1) / interval);
        ArmStop();
        auto handle = OpenRo(db);
        bool any_alert = false;
        uint64_t prev_stops = handle->GetStats().write_stops;
        uint64_t prev_pending = handle->GetStats().pending_compaction_bytes;
        int rise_run = 0;
        bool have_prev = false;
        for (uint64_t n = 0; !g_stop.load() && (count == 0 || n < count); ++n) {
            const lsm::Stats s = handle->GetStats();
            uint64_t delta = 0;
            const bool delta_stops_available = !have_prev || s.write_stops >= prev_stops;
            if (have_prev) {
                if (delta_stops_available) delta = s.write_stops - prev_stops;
                if (s.pending_compaction_bytes > prev_pending) ++rise_run;
                else rise_run = 0;
            }
            Report r("watch", a.Has("json"));
            r.Field("db", db);
            r.Field("sample", n);
            r.Field("interval_sec", interval);
            FillStats(&r, s, L, have_prev, delta, delta_stops_available,
                interval, rise_run, rise_need);
            if (have_prev && !delta_stops_available)
                r.Alert("write_stops cumulative counter regressed; interval delta unavailable");
            FillDisk(&r, ReadDisk(db), L.min_free_percent);
            const int rc = (quiet && !r.alerting())
                ? lsm::ops::kExitOk
                : r.Finish();
            if (rc != lsm::ops::kExitOk) any_alert = true;
            prev_stops = s.write_stops;
            prev_pending = s.pending_compaction_bytes;
            have_prev = true;
            if (count != 0 && n + 1 >= count) break;
            for (uint64_t slept = 0; slept < interval && !g_stop.load(); ++slept)
                std::this_thread::sleep_for(std::chrono::seconds(1));
        }
        return any_alert ? lsm::ops::kExitAlert : lsm::ops::kExitOk;
    }

    int CmdBackup(const Args& a) {
        const std::string db_path = NeedPath(a, "db", 1, "database path");
        const std::string dest = NeedPath(a, "dest", 2, "checkpoint directory");
        lsm::Options opt;
        opt.db_path = db_path;
        std::unique_ptr<lsm::DB> db;
        try {
            db = std::make_unique<lsm::DB>(opt);
        } catch (const std::exception& e) {
            DieError(std::string("backup needs exclusive access (stop the writer first): ") +
                e.what());
        }
        lsm::Status st = db->CreateCheckpoint(dest);
        if (!st.ok()) DieError(st.ToString());
        db.reset();

        uint64_t files = 0;
        uint64_t bytes = 0;
        std::error_code ec;
        for (const auto& ent : fs::directory_iterator(dest, ec)) {
            if (!ent.is_regular_file()) continue;
            ++files;
            bytes += static_cast<uint64_t>(ent.file_size(ec));
        }
        bool verified = false;
        std::string verify_error;
        try {
            lsm::Options ro;
            ro.db_path = dest;
            auto check = lsm::DB::OpenReadOnly(ro);
            (void)check->GetStats();
            verified = true;
        } catch (const std::exception& e) {
            verify_error = e.what();
        }
        Report r("backup", a.Has("json"));
        r.Field("db", db_path);
        r.Field("dest", dest);
        r.Field("files", files);
        r.Bytes("bytes", bytes);
        r.Field("verified", verified ? "yes" : "no");
        if (!verified) r.Alert("checkpoint did not reopen: " + verify_error);
        return r.Finish();
    }

    void CreateDemo(const std::string& path) {
        std::error_code ec;
        fs::remove_all(path, ec);
        fs::create_directories(path, ec);
        lsm::Options opt;
        opt.db_path = path;
        try {
            lsm::DB db(opt);
            for (int i = 0; i < 200; ++i)
                db.Put("demo_" + std::to_string(i), "value_" + std::to_string(i));
            db.Flush();
        } catch (const std::exception& e) {
            DieError(std::string("create demo failed: ") + e.what());
        }
    }

    // 把 GetProperty 的 `key=value` 行拆进报告。整段数字进 JSON 时保持数字。
    void AddProperty(Report* r, const std::string& name, const std::string& body) {
        r->Section(name);
        std::string line;
        for (size_t i = 0; i <= body.size(); ++i) {
            const char c = i < body.size() ? body[i] : '\n';
            if (c != '\n') { line.push_back(c); continue; }
            if (line.empty()) continue;
            const auto eq = line.find('=');
            if (eq == std::string::npos) {
                r->Field("text", line);
            } else {
                const std::string key = line.substr(0, eq);
                const std::string val = line.substr(eq + 1);
                uint64_t n = 0;
                if (lsm::ops::ParseBytes(val, &n) && val.find_first_not_of("0123456789") == std::string::npos)
                    r->Field(key, n);
                else
                    r->Field(key, val);
            }
            line.clear();
        }
    }

    int CmdDump(const Args& a) {
        const std::string db_path = NeedPath(a, "db", 1, "database path");
        if (a.Has("create-demo")) CreateDemo(db_path);
        const std::vector<std::string> all = {
            "lsm.stats", "lsm.level-files", "lsm.level-bytes",
            "lsm.write-path", "lsm.compaction", "lsm.pending" };
        std::vector<std::string> names = all;
        if (a.Has("property") && a.Get("property") != "--all" && !a.Get("property").empty())
            names = { a.Get("property") };
        auto db = OpenRo(db_path);
        Report r("dump", a.Has("json"));
        r.Field("db", db_path);
        bool bad = false;
        for (const auto& name : names) {
            std::string body;
            lsm::Status st = db->GetProperty(name, &body);
            if (!st.ok()) {
                r.Alert(name + ": " + st.ToString());
                bad = true;
                continue;
            }
            AddProperty(&r, name, body);
        }
        const int rc = r.Finish();
        if (bad && rc == lsm::ops::kExitOk) return lsm::ops::kExitAlert;
        return rc;
    }

    lsm::IntegrityMode VerifyMode(const Args& a) {
        if (!a.Has("mode") || a.Get("mode").empty() || a.Get("mode") == "full")
            return lsm::IntegrityMode::kFull;
        const std::string mode = a.Get("mode");
        if (mode == "sst") return lsm::IntegrityMode::kLiveSst;
        if (mode == "recovery") return lsm::IntegrityMode::kRecovery;
        if (mode == "readpath") return lsm::IntegrityMode::kReadPath;
        DieUsage("unknown --mode (use sst, recovery, readpath, or full)");
        return lsm::IntegrityMode::kNone;
    }

    int CmdVerify(const Args& a) {
        const std::string db_path = NeedPath(a, "db", 1, "database path");
        const lsm::IntegrityMode mode = VerifyMode(a);
        auto db = OpenRo(db_path);
        lsm::IntegrityReport report;
        const lsm::Status st = db->VerifyIntegrity(mode, &report);
        Report r("verify", a.Has("json"));
        r.Field("db", db_path);
        if (!a.Has("mode") || a.Get("mode").empty()) r.Field("mode", "full");
        else r.Field("mode", a.Get("mode"));
        if (st.IsCorruption()) {
            r.Field("proven", "no");
            r.Alert(st.ToString());
            // B15: 损坏时给出第一错误定位与中断前的部分进度（不构成通过证明）。
            if (report.first_error_found) {
                r.Field("first_error_file", report.first_error_file);
                r.Field("first_error_offset", report.first_error_offset);
                r.Field("first_error_message", report.first_error_message);
            }
            r.Field("sst_files_checked_before_error", report.sst_files_checked);
            r.Field("wal_segments_checked_before_error", report.wal_segments_checked);
            return r.Finish();
        }
        if (!st.ok()) DieError(st.ToString());
        r.Section("coverage");
        r.Field("modes_requested", report.modes_requested);
        r.Field("modes_completed", report.modes_completed);
        r.Field("sst_files", report.sst_files_checked);
        r.Field("data_blocks", report.data_blocks_checked);
        r.Field("meta_sst_files", report.meta_sst_files);
        r.Bytes("sst_bytes_scanned", report.sst_bytes_scanned);
        r.Field("version_manifest_number", report.version_manifest_number);
        r.Field("version_file_count", report.version_file_count);
        r.Field("wal_segments", report.wal_segments_checked);
        r.Field("wal_durable_records", report.wal_durable_records);
        r.Bytes("wal_bytes_scanned", report.wal_bytes_scanned);
        r.Bytes("wal_unconfirmed_bytes", report.wal_unconfirmed_bytes);
        r.Bytes("manifest_uncommitted_tail_bytes", report.manifest_uncommitted_tail_bytes);
        r.Field("keys_crosschecked", report.keys_crosschecked);
        r.Field("pinned_sequence", report.pinned_sequence);
        r.Field("manifest_last_sequence", report.manifest_last_sequence);
        r.Field("wal_generation_low", report.wal_generation_low);
        r.Field("wal_generation_high", report.wal_generation_high);
        r.Field("external_reference_model_checked", "no");
        r.Field("memtable_isolated_checked", "no");
        r.Field("obsolete_wal_checked", "no");
        r.Field("proven", "requested-modes-only");
        return r.Finish();
    }

}  // namespace

int RunOps(int argc, char** argv) {
    const Args a = lsm::ops::ParseArgs(argc, argv);
    if (a.Has("help") || a.cmd.empty()) {
        std::fputs(kUsage, stderr);
        return a.cmd.empty() && !a.Has("help") ? lsm::ops::kExitUsage : lsm::ops::kExitOk;
    }
    if (a.cmd == "status") return CmdStatus(a);
    if (a.cmd == "watch") return CmdWatch(a);
    if (a.cmd == "backup") return CmdBackup(a);
    if (a.cmd == "disk") return CmdDisk(a);
    if (a.cmd == "dump") return CmdDump(a);
    if (a.cmd == "verify") return CmdVerify(a);
    DieUsage("unknown command: " + a.cmd + "\n" + kUsage);
    return lsm::ops::kExitUsage;
}
