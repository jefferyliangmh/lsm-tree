// ============================================================================
// 文件: include/lsm/options_json.h
// 模块: 引擎配置序列化（手写 JSON，无外部依赖）
// 职责: Options ↔ 扁平 JSON 对象互转，供 lsm_tune 调优工具导出/加载
//       本机最佳参数文件；也可用于任何需要持久化配置的场景。
//
// 设计要点:
//   - 只支持"扁平对象 + 标量值"（字符串/数字/布尔），这正是 Options 的
//     形状；不引入通用 JSON 库，保持零依赖、可审计。
//   - 解析宽容: 未知键忽略（向前兼容新版工具产出的文件）；缺失键保持
//     传入 base 的值（向后兼容旧文件）。语法错误返回 false 并给出原因。
//   - 序列化字段与 options.h 一一对应（observed_write_read_ratio 与
//     disable_intra_l0 是库内回填的运行时量，不属于用户配置，不导出）。
//   - 枚举用展示名（leveled/skiplist/standard-bloom 等，与 options.h 的
//     *Name 函数一致），人类可读且跨版本稳定。
// 注意事项:
//   - 本组件只做格式转换，不做语义校验；阈值关系/2 的幂等约束由 DB
//     构造时校验（非法组合抛 std::invalid_argument）。加载方应先构造
//     DB 验证再使用。
//   - 数值统一按 double 解析后转型；超过 2^53 的整数会损失精度，现有
//     选项取值范围远小于该界限，安全。
// ============================================================================
#pragma once
#include <charconv>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <unordered_map>
#include <vector>
#include "lsm/options.h"

namespace lsm {
    namespace options_json {

        // --------------------------------------------------------------------
        // 内部: 扁平 JSON 值与解析器
        // --------------------------------------------------------------------
        namespace detail {

            // 一个标量值: 字符串 / 数字(按 double 存) / 布尔 / null。
            struct JsonValue {
                enum class Kind { kString, kNumber, kBool, kNull };
                Kind kind = Kind::kNull;
                std::string text;    // kString 时为解码后的字符串
                double number = 0;   // kNumber 时的数值
                bool flag = false;   // kBool 时的值
            };

            // 功能: 把 JSON 字符串转义为带引号的 JSON 字面量（控制字符转 \uXXXX）。
            inline std::string Quote(const std::string& s) {
                std::string out;
                out.reserve(s.size() + 2);
                out.push_back('"');
                for (unsigned char c : s) {
                    switch (c) {
                    case '"':  out += "\\\""; break;
                    case '\\': out += "\\\\"; break;
                    case '\n': out += "\\n"; break;
                    case '\r': out += "\\r"; break;
                    case '\t': out += "\\t"; break;
                    default:
                        if (c < 0x20) {
                            char buf[8];
                            std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                            out += buf;
                        } else {
                            out.push_back(static_cast<char>(c));
                        }
                    }
                }
                out.push_back('"');
                return out;
            }

            // 递归下降解析器: 只实现本项目需要的子集（扁平对象 + 标量）。
            // 遇到嵌套对象/数组直接报错——Options 没有这种形状，出现即异常。
            class Parser {
            public:
                explicit Parser(const std::string& text) : s_(text) {}

                // 功能: 解析顶层对象到 out。成功 true；失败 false 且 error 有原因。
                bool ParseObject(std::unordered_map<std::string, JsonValue>* out,
                    std::string* error) {
                    SkipWs();
                    if (!Expect('{', error)) return false;
                    SkipWs();
                    if (Peek() == '}') { ++i_; return true; }
                    for (;;) {
                        SkipWs();
                        std::string key;
                        if (!ParseString(&key, error)) return false;
                        SkipWs();
                        if (!Expect(':', error)) return false;
                        SkipWs();
                        JsonValue v;
                        if (!ParseValue(&v, error)) return false;
                        (*out)[std::move(key)] = std::move(v);
                        SkipWs();
                        const char c = Peek();
                        if (c == ',') { ++i_; continue; }
                        if (c == '}') { ++i_; return true; }
                        return Fail(error, "expected ',' or '}'");
                    }
                }

            private:
                const std::string& s_;
                size_t i_ = 0;

                char Peek() const { return i_ < s_.size() ? s_[i_] : '\0'; }
                void SkipWs() {
                    while (i_ < s_.size()) {
                        const char c = s_[i_];
                        if (c == ' ' || c == '\t' || c == '\n' || c == '\r') ++i_;
                        else break;
                    }
                }
                bool Fail(std::string* error, const char* msg) {
                    if (error) *error = std::string(msg) + " at offset " + std::to_string(i_);
                    return false;
                }
                bool Expect(char c, std::string* error) {
                    if (Peek() != c) return Fail(error, "unexpected character");
                    ++i_;
                    return true;
                }
                bool Literal(const char* lit) {
                    const size_t n = std::char_traits<char>::length(lit);
                    if (s_.compare(i_, n, lit) != 0) return false;
                    i_ += n;
                    return true;
                }

                // 解析带引号字符串（含 \" \\ \/ \b \f \n \r \t \uXXXX 转义）。
                // \uXXXX 按 UTF-8 编码输出；代理对合并为单个码点。
                bool ParseString(std::string* out, std::string* error) {
                    if (!Expect('"', error)) return false;
                    out->clear();
                    while (i_ < s_.size()) {
                        const char c = s_[i_++];
                        if (c == '"') return true;
                        if (c != '\\') { out->push_back(c); continue; }
                        if (i_ >= s_.size()) return Fail(error, "unterminated escape");
                        const char e = s_[i_++];
                        switch (e) {
                        case '"': out->push_back('"'); break;
                        case '\\': out->push_back('\\'); break;
                        case '/': out->push_back('/'); break;
                        case 'b': out->push_back('\b'); break;
                        case 'f': out->push_back('\f'); break;
                        case 'n': out->push_back('\n'); break;
                        case 'r': out->push_back('\r'); break;
                        case 't': out->push_back('\t'); break;
                        case 'u': {
                            uint32_t cp = 0;
                            if (!ParseHex4(&cp, error)) return false;
                            // 高代理: 必须紧跟 \uXXXX 低代理，合并成完整码点。
                            if (cp >= 0xD800 && cp <= 0xDBFF) {
                                if (i_ + 1 >= s_.size() || s_[i_] != '\\' || s_[i_ + 1] != 'u')
                                    return Fail(error, "lone high surrogate");
                                i_ += 2;
                                uint32_t lo = 0;
                                if (!ParseHex4(&lo, error)) return false;
                                if (lo < 0xDC00 || lo > 0xDFFF)
                                    return Fail(error, "invalid low surrogate");
                                cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                            } else if (cp >= 0xDC00 && cp <= 0xDFFF) {
                                return Fail(error, "lone low surrogate");
                            }
                            AppendUtf8(out, cp);
                            break;
                        }
                        default: return Fail(error, "invalid escape");
                        }
                    }
                    return Fail(error, "unterminated string");
                }

                bool ParseHex4(uint32_t* out, std::string* error) {
                    if (i_ + 4 > s_.size()) return Fail(error, "truncated \\u escape");
                    *out = 0;
                    for (int k = 0; k < 4; ++k) {
                        const char c = s_[i_++];
                        uint32_t d = 0;
                        if (c >= '0' && c <= '9') d = static_cast<uint32_t>(c - '0');
                        else if (c >= 'a' && c <= 'f') d = static_cast<uint32_t>(c - 'a' + 10);
                        else if (c >= 'A' && c <= 'F') d = static_cast<uint32_t>(c - 'A' + 10);
                        else return Fail(error, "invalid hex digit");
                        *out = (*out << 4) | d;
                    }
                    return true;
                }

                static void AppendUtf8(std::string* out, uint32_t cp) {
                    if (cp < 0x80) {
                        out->push_back(static_cast<char>(cp));
                    } else if (cp < 0x800) {
                        out->push_back(static_cast<char>(0xC0 | (cp >> 6)));
                        out->push_back(static_cast<char>(0x80 | (cp & 0x3F)));
                    } else if (cp < 0x10000) {
                        out->push_back(static_cast<char>(0xE0 | (cp >> 12)));
                        out->push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
                        out->push_back(static_cast<char>(0x80 | (cp & 0x3F)));
                    } else {
                        out->push_back(static_cast<char>(0xF0 | (cp >> 18)));
                        out->push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
                        out->push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
                        out->push_back(static_cast<char>(0x80 | (cp & 0x3F)));
                    }
                }

                bool ParseValue(JsonValue* v, std::string* error) {
                    const char c = Peek();
                    if (c == '"') {
                        v->kind = JsonValue::Kind::kString;
                        return ParseString(&v->text, error);
                    }
                    if (c == '{' || c == '[')
                        return Fail(error, "nested object/array not supported");
                    if (Literal("true")) {
                        v->kind = JsonValue::Kind::kBool; v->flag = true; return true;
                    }
                    if (Literal("false")) {
                        v->kind = JsonValue::Kind::kBool; v->flag = false; return true;
                    }
                    if (Literal("null")) { v->kind = JsonValue::Kind::kNull; return true; }
                    // 数字: 截取 [-0-9.eE+] 连续段交给 strtod 严格校验。
                    const size_t start = i_;
                    while (i_ < s_.size()) {
                        const char d = s_[i_];
                        if ((d >= '0' && d <= '9') || d == '-' || d == '+' ||
                            d == '.' || d == 'e' || d == 'E') ++i_;
                        else break;
                    }
                    if (i_ == start) return Fail(error, "invalid value");
                    const std::string num = s_.substr(start, i_ - start);
                    char* end = nullptr;
                    v->number = std::strtod(num.c_str(), &end);
                    if (end != num.c_str() + num.size())
                        return Fail(error, "invalid number");
                    v->kind = JsonValue::Kind::kNumber;
                    return true;
                }
            };

            // 从 map 取值的辅助: 键不存在返回 false（调用方保持 base 值）。
            inline bool GetNumber(const std::unordered_map<std::string, JsonValue>& m,
                const char* key, double* out) {
                const auto it = m.find(key);
                if (it == m.end() || it->second.kind != JsonValue::Kind::kNumber) return false;
                *out = it->second.number;
                return true;
            }
            inline bool GetBool(const std::unordered_map<std::string, JsonValue>& m,
                const char* key, bool* out) {
                const auto it = m.find(key);
                if (it == m.end() || it->second.kind != JsonValue::Kind::kBool) return false;
                *out = it->second.flag;
                return true;
            }
            inline bool GetString(const std::unordered_map<std::string, JsonValue>& m,
                const char* key, std::string* out) {
                const auto it = m.find(key);
                if (it == m.end() || it->second.kind != JsonValue::Kind::kString) return false;
                *out = it->second.text;
                return true;
            }

        } // namespace detail

        // --------------------------------------------------------------------
        // 序列化: Options → JSON 文本
        // --------------------------------------------------------------------

        // 功能: 把 Options 全部用户可配字段序列化为缩进 JSON 对象文本。
        // 说明: observed_write_read_ratio / disable_intra_l0 为库内运行时量，不导出。
        inline std::string Serialize(const Options& opt) {
            std::string s = "{\n";
            const auto str = [&s](const char* k, const std::string& v) {
                s += "  "; s += detail::Quote(k); s += ": ";
                s += detail::Quote(v); s += ",\n";
            };
            const auto num = [&s](const char* k, double v) {
                char buf[64];
                // %.17g 保证 double 往返精度；整数值输出不带小数点。
                std::snprintf(buf, sizeof(buf), "%.17g", v);
                s += "  "; s += detail::Quote(k); s += ": "; s += buf; s += ",\n";
            };
            const auto boolean = [&s](const char* k, bool v) {
                s += "  "; s += detail::Quote(k); s += ": ";
                s += v ? "true" : "false"; s += ",\n";
            };
            str("db_path", opt.db_path);
            num("memtable_bytes", static_cast<double>(opt.memtable_bytes));
            num("memtable_entries", static_cast<double>(opt.memtable_entries));
            num("bloom_bits_per_key", opt.bloom_bits_per_key);
            num("index_interval", opt.index_interval);
            num("level0_trigger", opt.level0_trigger);
            num("l0_compaction_oldest_n", opt.l0_compaction_oldest_n);
            num("max_levels", opt.max_levels);
            num("hybrid_ratio_window", static_cast<double>(opt.hybrid_ratio_window));
            num("max_wal_bytes", static_cast<double>(opt.max_wal_bytes));
            num("max_parallel_compactions", opt.max_parallel_compactions);
            num("background_write_rate", static_cast<double>(opt.background_write_rate));
            // C.5: 压缩配置序列化（字符串名，与 CompressionTypeName 一致）。
            str("compression", CompressionTypeName(opt.compression));
            str("bottommost_compression", CompressionTypeName(opt.bottommost_compression));
            boolean("use_bottommost_compression", opt.use_bottommost_compression);
            boolean("sync_wal", opt.sync_wal);
            boolean("wal_cas", opt.wal_cas);
            num("wal_sync_interval_us", opt.wal_sync_interval_us);
            num("wal_bytes_per_sync", static_cast<double>(opt.wal_bytes_per_sync));
            num("wal_group_commit_us", opt.wal_group_commit_us);
            num("wal_cas_batch_us", opt.wal_cas_batch_us);
            boolean("wal_cas_batch_adaptive", opt.wal_cas_batch_adaptive);
            num("wal_cas_completion_spin_iterations", opt.wal_cas_completion_spin_iterations);
            num("wal_preallocate_bytes", static_cast<double>(opt.wal_preallocate_bytes));
            str("wal_recovery_mode", WalRecoveryModeName(opt.wal_recovery_mode));
            str("manifest_recovery_mode", ManifestRecoveryModeName(opt.manifest_recovery_mode));
            boolean("use_bloom", opt.use_bloom);
            num("bg_interval_ms", opt.bg_interval_ms);
            num("block_restart_interval", static_cast<double>(opt.block_restart_interval));
            num("block_size", static_cast<double>(opt.block_size));
            num("block_cache_capacity", static_cast<double>(opt.block_cache_capacity));
            num("block_cache_shard_bits", opt.block_cache_shard_bits);
            num("max_file_size", static_cast<double>(opt.max_file_size));
            num("max_bytes_for_level_base", static_cast<double>(opt.max_bytes_for_level_base));
            num("max_bytes_for_level_multiplier", opt.max_bytes_for_level_multiplier);
            num("immutable_slowdown_threshold", static_cast<double>(opt.immutable_slowdown_threshold));
            num("immutable_stop_threshold", static_cast<double>(opt.immutable_stop_threshold));
            num("write_slowdown_delay_ms", opt.write_slowdown_delay_ms);
            boolean("collect_write_path_stats", opt.collect_write_path_stats);
            str("compaction_style", CompactionStyleName(opt.compaction_style));
            num("tiered_fanout", opt.tiered_fanout);
            num("hybrid_write_heavy_ratio", opt.hybrid_write_heavy_ratio);
            num("hybrid_leveled_from", opt.hybrid_leveled_from);
            num("flush_threads", opt.flush_threads);
            num("compaction_threads", opt.compaction_threads);
            num("max_compaction_backlog", static_cast<double>(opt.max_compaction_backlog));
            boolean("pipelined_compaction_io", opt.pipelined_compaction_io);
            boolean("compaction_heap_merge", opt.compaction_heap_merge);
            str("memtable_type", MemTableTypeName(opt.memtable_type));
            str("filter_kind", FilterKindName(opt.filter_kind));
            num("bloom_target_fpr", opt.bloom_target_fpr);
            num("bloom_bits_min", opt.bloom_bits_min);
            num("bloom_bits_max", opt.bloom_bits_max);
            num("memtable_shards", opt.memtable_shards);
            num("manifest_compaction_records", static_cast<double>(opt.manifest_compaction_records));
            num("manifest_compaction_bytes", static_cast<double>(opt.manifest_compaction_bytes));
            num("file_number_reservation_size", static_cast<double>(opt.file_number_reservation_size));
            num("wal_spin_ns", opt.wal_spin_ns);
            boolean("wal_direct_encode", opt.wal_direct_encode);
            boolean("lock_free_backpressure", opt.lock_free_backpressure);
            num("write_buffer_bytes", static_cast<double>(opt.write_buffer_bytes));
            boolean("async_rotation_io", opt.async_rotation_io);
            num("parallel_flush_builders", opt.parallel_flush_builders);
            // 去掉最后一个逗号，收尾。
            if (s.size() >= 2 && s[s.size() - 2] == ',') s.erase(s.size() - 2, 1);
            s += "}\n";
            return s;
        }

        // --------------------------------------------------------------------
        // 反序列化: JSON 文本 → Options（缺失键保持 base 值，未知键忽略）
        // --------------------------------------------------------------------

        // 功能: 解析 JSON 并把出现的键写入 *opt（以传入值为基底）。
        // 返回: 成功 true；语法错误/类型不符 false 且 error 给出原因。
        // 注意: 不做语义校验（阈值关系等由 DB 构造校验）。
        inline bool Deserialize(const std::string& text, Options* opt, std::string* error) {
            if (!opt) { if (error) *error = "null output"; return false; }
            std::unordered_map<std::string, detail::JsonValue> m;
            detail::Parser parser(text);
            if (!parser.ParseObject(&m, error)) return false;

            double d = 0;
            bool b = false;
            std::string str;
            const auto set_size = [&m, &d](const char* k, size_t* field) {
                if (detail::GetNumber(m, k, &d) && d >= 0)
                    *field = static_cast<size_t>(d);
            };
            const auto set_u64 = [&m, &d](const char* k, uint64_t* field) {
                if (detail::GetNumber(m, k, &d) && d >= 0)
                    *field = static_cast<uint64_t>(d);
            };
            const auto set_u32 = [&m, &d](const char* k, uint32_t* field) {
                if (detail::GetNumber(m, k, &d) && d >= 0)
                    *field = static_cast<uint32_t>(d);
            };
            const auto set_int = [&m, &d](const char* k, int* field) {
                if (detail::GetNumber(m, k, &d))
                    *field = static_cast<int>(d);
            };
            const auto set_double = [&m, &d](const char* k, double* field) {
                if (detail::GetNumber(m, k, &d)) *field = d;
            };
            const auto set_bool = [&m, &b](const char* k, bool* field) {
                if (detail::GetBool(m, k, &b)) *field = b;
            };

            if (detail::GetString(m, "db_path", &str)) opt->db_path = str;
            set_size("memtable_bytes", &opt->memtable_bytes);
            set_size("memtable_entries", &opt->memtable_entries);
            set_int("bloom_bits_per_key", &opt->bloom_bits_per_key);
            set_int("index_interval", &opt->index_interval);
            set_int("level0_trigger", &opt->level0_trigger);
            set_int("l0_compaction_oldest_n", &opt->l0_compaction_oldest_n);
            set_int("max_levels", &opt->max_levels);
            set_u64("hybrid_ratio_window", &opt->hybrid_ratio_window);
            set_size("max_wal_bytes", &opt->max_wal_bytes);
            set_int("max_parallel_compactions", &opt->max_parallel_compactions);
            set_u64("background_write_rate", &opt->background_write_rate);
            // C.5: 压缩配置反序列化（字符串名 → 枚举）。
            if (detail::GetString(m, "compression", &str)) {
                if (str == "lz4") opt->compression = CompressionType::kLZ4;
                else if (str == "zstd") opt->compression = CompressionType::kZstd;
                else if (str == "none") opt->compression = CompressionType::kNone;
                else { if (error) *error = "unknown compression: " + str; return false; }
            }
            if (detail::GetString(m, "bottommost_compression", &str)) {
                if (str == "lz4") opt->bottommost_compression = CompressionType::kLZ4;
                else if (str == "zstd") opt->bottommost_compression = CompressionType::kZstd;
                else if (str == "none") opt->bottommost_compression = CompressionType::kNone;
                else { if (error) *error = "unknown bottommost_compression: " + str; return false; }
            }
            set_bool("use_bottommost_compression", &opt->use_bottommost_compression);
            set_bool("sync_wal", &opt->sync_wal);
            set_bool("wal_cas", &opt->wal_cas);
            set_u32("wal_sync_interval_us", &opt->wal_sync_interval_us);
            set_size("wal_bytes_per_sync", &opt->wal_bytes_per_sync);
            set_u32("wal_group_commit_us", &opt->wal_group_commit_us);
            set_u32("wal_cas_batch_us", &opt->wal_cas_batch_us);
            set_bool("wal_cas_batch_adaptive", &opt->wal_cas_batch_adaptive);
            set_u32("wal_cas_completion_spin_iterations", &opt->wal_cas_completion_spin_iterations);
            set_size("wal_preallocate_bytes", &opt->wal_preallocate_bytes);
            if (detail::GetString(m, "wal_recovery_mode", &str)) {
                if (str == "tolerate-tail") opt->wal_recovery_mode = WalRecoveryMode::kTolerateCorruptedTail;
                else if (str == "absolute-consistency") opt->wal_recovery_mode = WalRecoveryMode::kAbsoluteConsistency;
                else if (str == "point-in-time") opt->wal_recovery_mode = WalRecoveryMode::kPointInTime;
                else { if (error) *error = "unknown wal_recovery_mode: " + str; return false; }
            }
            if (detail::GetString(m, "manifest_recovery_mode", &str)) {
                if (str == "strict") opt->manifest_recovery_mode = ManifestRecoveryMode::kStrict;
                else if (str == "truncate-tail") opt->manifest_recovery_mode = ManifestRecoveryMode::kTruncateTail;
                else { if (error) *error = "unknown manifest_recovery_mode: " + str; return false; }
            }
            set_bool("use_bloom", &opt->use_bloom);
            set_int("bg_interval_ms", &opt->bg_interval_ms);
            set_size("block_restart_interval", &opt->block_restart_interval);
            set_size("block_size", &opt->block_size);
            set_size("block_cache_capacity", &opt->block_cache_capacity);
            set_int("block_cache_shard_bits", &opt->block_cache_shard_bits);
            set_size("max_file_size", &opt->max_file_size);
            set_size("max_bytes_for_level_base", &opt->max_bytes_for_level_base);
            set_double("max_bytes_for_level_multiplier", &opt->max_bytes_for_level_multiplier);
            set_size("immutable_slowdown_threshold", &opt->immutable_slowdown_threshold);
            set_size("immutable_stop_threshold", &opt->immutable_stop_threshold);
            set_u32("write_slowdown_delay_ms", &opt->write_slowdown_delay_ms);
            set_bool("collect_write_path_stats", &opt->collect_write_path_stats);
            if (detail::GetString(m, "compaction_style", &str)) {
                if (str == "leveled") opt->compaction_style = CompactionStyle::kLeveled;
                else if (str == "size-tiered") opt->compaction_style = CompactionStyle::kSizeTiered;
                else if (str == "hybrid") opt->compaction_style = CompactionStyle::kHybrid;
                else { if (error) *error = "unknown compaction_style: " + str; return false; }
            }
            set_int("tiered_fanout", &opt->tiered_fanout);
            set_double("hybrid_write_heavy_ratio", &opt->hybrid_write_heavy_ratio);
            set_int("hybrid_leveled_from", &opt->hybrid_leveled_from);
            set_int("flush_threads", &opt->flush_threads);
            set_int("compaction_threads", &opt->compaction_threads);
            set_size("max_compaction_backlog", &opt->max_compaction_backlog);
            set_bool("pipelined_compaction_io", &opt->pipelined_compaction_io);
            set_bool("compaction_heap_merge", &opt->compaction_heap_merge);
            if (detail::GetString(m, "memtable_type", &str)) {
                if (str == "skiplist") opt->memtable_type = MemTableType::kSkipList;
                else if (str == "append-only-simd") opt->memtable_type = MemTableType::kAppendOnlySimd;
                else { if (error) *error = "unknown memtable_type: " + str; return false; }
            }
            if (detail::GetString(m, "filter_kind", &str)) {
                if (str == "standard-bloom") opt->filter_kind = FilterKind::kStandardBloom;
                else if (str == "adaptive-bloom") opt->filter_kind = FilterKind::kAdaptiveBloom;
                else if (str == "learned-bloom") opt->filter_kind = FilterKind::kLearnedBloom;
                else { if (error) *error = "unknown filter_kind: " + str; return false; }
            }
            set_double("bloom_target_fpr", &opt->bloom_target_fpr);
            set_int("bloom_bits_min", &opt->bloom_bits_min);
            set_int("bloom_bits_max", &opt->bloom_bits_max);
            set_int("memtable_shards", &opt->memtable_shards);
            set_u64("manifest_compaction_records", &opt->manifest_compaction_records);
            set_u64("manifest_compaction_bytes", &opt->manifest_compaction_bytes);
            set_u64("file_number_reservation_size", &opt->file_number_reservation_size);
            set_u32("wal_spin_ns", &opt->wal_spin_ns);
            set_bool("wal_direct_encode", &opt->wal_direct_encode);
            set_bool("lock_free_backpressure", &opt->lock_free_backpressure);
            set_size("write_buffer_bytes", &opt->write_buffer_bytes);
            set_bool("async_rotation_io", &opt->async_rotation_io);
            set_int("parallel_flush_builders", &opt->parallel_flush_builders);
            return true;
        }

    } // namespace options_json
} // namespace lsm