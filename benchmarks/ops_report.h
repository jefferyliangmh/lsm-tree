#pragma once
// ============================================================================
// 文件: benchmarks/ops_report.h
// 模块: 运维工具共用的参数、文本表格与 JSON 输出
// 职责: 让 lsm_ops / lsm_dump 的外观和退出码一致。不引入第三方库：
//       C++20 即可在 Windows / Linux 离线构建；文本是定宽表格，
//       --json 是单行 UTF-8 JSON（watch 为每样本一行 JSONL）。
// 退出码: 0 健康或成功；1 告警或命令未完成；2 用法错误；3 打不开库或 I/O 失败。
// ============================================================================
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <map>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

namespace lsm::ops {

    inline constexpr int kExitOk = 0;
    inline constexpr int kExitAlert = 1;
    inline constexpr int kExitUsage = 2;
    inline constexpr int kExitError = 3;

    inline void DieUsage(const std::string& msg) {
        std::fprintf(stderr, "lsm-ops: %s\n", msg.c_str());
        std::exit(kExitUsage);
    }

    inline void DieError(const std::string& msg) {
        std::fprintf(stderr, "lsm-ops: %s\n", msg.c_str());
        std::exit(kExitError);
    }

    // 功能: 当前时间的 UTC ISO-8601，秒精度。工具输出的时间列都用这个格式。
    inline std::string NowIso() {
        const std::time_t t = std::time(nullptr);
        std::tm tm{};
#if defined(_WIN32)
        gmtime_s(&tm, &t);
#else
        gmtime_r(&t, &tm);
#endif
        char buf[32];
        std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &tm);
        return buf;
    }

    // 功能: 把字节数收成短单位，表格用。JSON 里仍写原始整数。
    inline std::string HumanBytes(uint64_t n) {
        const char* unit[] = { "B", "KiB", "MiB", "GiB", "TiB" };
        double v = static_cast<double>(n);
        int i = 0;
        while (v >= 1024.0 && i < 4) { v /= 1024.0; ++i; }
        char buf[32];
        if (i == 0) std::snprintf(buf, sizeof(buf), "%llu B", (unsigned long long)n);
        else std::snprintf(buf, sizeof(buf), "%.1f %s", v, unit[i]);
        return buf;
    }

    // 功能: 解析 100 / 100K / 100KiB / 100M / 100G。非法返回 false。
    inline bool ParseBytes(const std::string& s, uint64_t* out) {
        if (s.empty() || !out) return false;
        char* end = nullptr;
        const double v = std::strtod(s.c_str(), &end);
        if (end == s.c_str() || v < 0) return false;
        std::string u(end);
        while (!u.empty() && (u.back() == ' ' || u.back() == 'B' || u.back() == 'b')) u.pop_back();
        uint64_t mul = 1;
        if (u.empty()) mul = 1;
        else if (u == "K" || u == "k" || u == "Ki" || u == "ki") mul = 1024ull;
        else if (u == "M" || u == "m" || u == "Mi" || u == "mi") mul = 1024ull * 1024;
        else if (u == "G" || u == "g" || u == "Gi" || u == "gi") mul = 1024ull * 1024 * 1024;
        else return false;
        *out = static_cast<uint64_t>(v * static_cast<double>(mul));
        return true;
    }

    struct Args {
        std::string cmd;
        std::vector<std::string> pos;                 // 含子命令，pos[0] == cmd
        std::map<std::string, std::string> opt;       // --key → 值；开关的值为空串

        bool Has(const std::string& k) const { return opt.find(k) != opt.end(); }
        std::string Get(const std::string& k, const std::string& def = "") const {
            auto it = opt.find(k);
            return it == opt.end() ? def : it->second;
        }
        uint64_t GetU64(const std::string& k, uint64_t def) const {
            if (!Has(k)) return def;
            uint64_t v = 0;
            if (!ParseBytes(Get(k), &v))
                DieUsage("--" + k + " expects a number (optional K/M/G suffix)");
            return v;
        }
    };

    inline bool key_is_switch(const std::string& key) {
        return key == "json" || key == "quiet" || key == "create-demo" || key == "help";
    }

    inline Args ParseArgs(int argc, char** argv) {
        Args a;
        for (int i = 1; i < argc; ++i) {
            std::string s = argv[i];
            if (s == "-h" || s == "--help" || s == "help") {
                a.opt["help"] = "";
                continue;
            }
            if (s.rfind("--", 0) != 0) {
                a.pos.push_back(s);
                continue;
            }
            s = s.substr(2);
            std::string key = s;
            std::string val;
            bool has_val = false;
            const auto eq = s.find('=');
            // 开关不能吃掉后面的路径。其余旗标用 `--k v` 或 `--k=v`。
            const bool is_switch = key_is_switch(s.substr(0, eq));
            if (eq != std::string::npos) {
                key = s.substr(0, eq);
                val = s.substr(eq + 1);
                has_val = true;
            } else if (!is_switch && i + 1 < argc && std::string(argv[i + 1]).rfind('-', 0) != 0) {
                val = argv[++i];
                has_val = true;
            } else {
                key = s;
            }
            if (key.empty()) DieUsage("empty flag");
            a.opt[key] = has_val ? val : "";
        }
        if (!a.pos.empty()) a.cmd = a.pos[0];
        return a;
    }

    inline std::string JsonEscape(const std::string& s) {
        std::string o;
        o.reserve(s.size() + 8);
        for (unsigned char c : s) {
            switch (c) {
            case '"': o += "\\\""; break;
            case '\\': o += "\\\\"; break;
            case '\n': o += "\\n"; break;
            case '\r': o += "\\r"; break;
            case '\t': o += "\\t"; break;
            default:
                if (c < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                    o += buf;
                } else {
                    o += static_cast<char>(c);
                }
            }
        }
        return o;
    }

    // 一个命令一份报告。字段按出现顺序进入当前小节；JSON 里每个小节是一个对象。
    class Report {
    public:
        Report(std::string command, bool json)
            : command_(std::move(command)), json_(json), time_(NowIso()) {}

        void Section(const std::string& name) {
            section_ = name;
            if (section_order_.empty() || section_order_.back() != name) {
                bool seen = false;
                for (const auto& s : section_order_)
                    if (s == name) seen = true;
                if (!seen) section_order_.push_back(name);
            }
        }

        void Field(const std::string& key, const std::string& value) {
            items_[section_].push_back({ key, value, false });
        }
        void Field(const std::string& key, uint64_t value) {
            items_[section_].push_back({ key, std::to_string(value), true });
        }
        void Bytes(const std::string& key, uint64_t value) {
            // 文本列给人看的单位；JSON 写原始字节，避免单位歧义。
            if (json_) Field(key, value);
            else Field(key, HumanBytes(value));
        }
        void Alert(const std::string& msg) { alerts_.push_back(msg); }
        void Level(int level, uint64_t files, uint64_t bytes) {
            levels_.push_back({ level, files, bytes });
        }

        // 功能: 打印报告。返回进程退出码（有告警为 1）。
        int Finish(const char* result_if_ok = "ok") {
            const char* result = alerts_.empty() ? result_if_ok : "alert";
            if (json_) PrintJson(result);
            else PrintText(result);
            std::fflush(stdout);
            return alerts_.empty() ? kExitOk : kExitAlert;
        }

        bool json() const { return json_; }
        bool alerting() const { return !alerts_.empty(); }

    private:
        struct Item { std::string key, value; bool number = false; };
        struct LevelRow { int level; uint64_t files, bytes; };

        void PrintText(const char* result) {
            std::printf("lsm-ops %s\n", command_.c_str());
            Line("result", result);
            Line("time", time_);
            if (items_.count("main")) {
                for (const auto& it : items_["main"]) Line(it.key.c_str(), it.value);
            }
            for (const auto& name : section_order_) {
                if (name == "main" || !items_.count(name)) continue;
                std::printf("\n%s\n", name.c_str());
                for (const auto& it : items_[name]) Line(it.key.c_str(), it.value);
                if (name == "stats") PrintLevelsText();
            }
            if (!HasSection("stats")) PrintLevelsText();
            std::printf("\nalerts\n");
            if (alerts_.empty()) std::printf("  none\n");
            else for (const auto& a : alerts_) std::printf("  %s\n", a.c_str());
        }

        void PrintJson(const char* result) {
            std::printf("{\"tool\":\"lsm-ops\",\"command\":\"%s\",\"result\":\"%s\",\"time\":\"%s\"",
                JsonEscape(command_).c_str(), result, time_.c_str());
            if (items_.count("main")) {
                for (const auto& it : items_["main"]) EmitItem(it);
            }
            for (const auto& name : section_order_) {
                if (name == "main" || !items_.count(name)) continue;
                std::printf(",\"%s\":{", JsonEscape(name).c_str());
                bool first = true;
                for (const auto& it : items_[name]) {
                    if (!first) std::printf(",");
                    first = false;
                    EmitItemBody(it);
                }
                std::printf("}");
            }
            if (!levels_.empty()) {
                std::printf(",\"levels\":[");
                bool first = true;
                for (const auto& lv : levels_) {
                    if (lv.level != 0 && lv.files == 0 && lv.bytes == 0) continue;
                    if (!first) std::printf(",");
                    first = false;
                    std::printf("{\"level\":%d,\"files\":%llu,\"bytes\":%llu}",
                        lv.level, (unsigned long long)lv.files, (unsigned long long)lv.bytes);
                }
                std::printf("]");
            }
            std::printf(",\"alerts\":[");
            for (size_t i = 0; i < alerts_.size(); ++i) {
                if (i) std::printf(",");
                std::printf("\"%s\"", JsonEscape(alerts_[i]).c_str());
            }
            std::printf("]}\n");
        }

        static void EmitItem(const Item& it) {
            std::printf(",");
            EmitItemBody(it);
        }
        static void EmitItemBody(const Item& it) {
            std::printf("\"%s\":", JsonEscape(it.key).c_str());
            if (it.number) std::printf("%s", it.value.c_str());
            else std::printf("\"%s\"", JsonEscape(it.value).c_str());
        }

        static void Line(const char* key, const std::string& value) {
            std::printf("  %-28s %s\n", key, value.c_str());
        }

        bool HasSection(const std::string& name) const {
            return items_.find(name) != items_.end();
        }

        void PrintLevelsText() const {
            if (levels_.empty()) return;
            std::printf("\nlevels\n");
            std::printf("  %-8s %10s %14s\n", "level", "files", "bytes");
            for (const auto& lv : levels_) {
                if (lv.level != 0 && lv.files == 0 && lv.bytes == 0) continue;
                std::printf("  L%-7d %10llu %14s\n", lv.level,
                    (unsigned long long)lv.files, HumanBytes(lv.bytes).c_str());
            }
        }

        std::string command_;
        bool json_ = false;
        std::string time_;
        std::string section_ = "main";
        std::vector<std::string> section_order_;
        std::map<std::string, std::vector<Item>> items_;
        std::vector<std::string> alerts_;
        std::vector<LevelRow> levels_;
    };

}  // namespace lsm::ops
