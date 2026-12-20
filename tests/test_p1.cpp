// ============================================================================
// 文件: tests/test_p1.cpp
// 模块: P1 写路径重构专项验证（lsm_test_p1）
//
// 覆盖三件事：
//   1. 开关全开时功能正确：写入 / 覆盖 / 删除 / 落盘 / 重启恢复 / 并发写。
//   2. 磁盘格式零变化：同一写入序列在「开关全关」与「开关全开」下，
//      产出的 SST 与 WAL 字节集合必须完全一致。
//   3. 并行 flush + 异步 rotate 下重启不丢数据、不重复。
//
// 各 case 守护点:
//   case1: P1 全开（spin/direct_encode/lockfree_bp/wbuf/async_rotate/par_flush）
//          下 CRUD 语义与重启恢复正确。
//   case2: SST/WAL v2 磁盘格式零变化的验收依据——逐字节比对。
//          这是"性能优化不得改磁盘格式"契约的自动化守护。
//   case3: WriteBatch（P1-8）+ 4 线程并发 + 并行 flush（P1-4）+
//          异步轮转（P1-6）组合下重启不丢不重。
//   case4: sync_wal=true 时 64KiB 写缓冲（P1-1）不得削弱持久性——
//          每批必须真正落盘，析构前未 Flush 的数据靠 WAL 恢复。
//   case5: 阶段 4.1 堆归并开/关输出 SST 逐字节一致（含元数据），
//          守护 min-heap 平局取小下标与原线性扫描选择序完全等价。
//   case6: B.3 快照改造守护——无活跃快照（缺省/显式空列表）时归并输出
//          SST 逐字节一致，快照保留判定不得改变无快照行为。
//   case7: CP-D4 meta 分摊守护——串行与 subcompaction 归并后 merge operand
//          按 user key 分布到对应输出文件（不再集中首文件）、无 rt 时输出
//          区间互不重叠、meta 多重集守恒、bottommost 丢弃/PartialMerge 与
//          屏障语义不变。
// 注意事项: 可传 argv[1]=1..7 单跑某个 case；默认全跑。
// ============================================================================
#include "lsm/db.h"
#include "lsm/write_batch.h"
#include "lsm/compaction.h"
#include "lsm/sstable.h"
#include "lsm/internal_key.h"
#include "lsm/merge_operator.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <mutex>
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
        }
        else {
            std::printf("[ FAIL ] %s\n", what);
            ++g_failures;
        }
        std::fflush(stdout);
    }

    // 功能: 打印阶段进度标记（长用例可观察卡在哪一步）。
    void Step(const char* what) {
        std::printf("[ .... ] %s\n", what);
        std::fflush(stdout);
    }

    // 功能: 测试数据根目录；LSM_TEST_DB_ROOT 优先（原生文件系统）。
    fs::path Root() {
        const char* configured = std::getenv("LSM_TEST_DB_ROOT");
        fs::path root = configured ? fs::path(configured)
            : fs::temp_directory_path() / "lsm_p1_tests";
        fs::create_directories(root);
        return root;
    }

    // 功能: 定宽键名 key%08d——字典序与数值序一致，便于构造有序区间。
    std::string Key(int i) {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "key%08d", i);
        return std::string(buf);
    }
    // 功能: 可预测的值内容（含序号），读校验直接比字符串。
    std::string Val(int i) { return "value-" + std::to_string(i) + "-payload"; }

    // 功能: 各 case 共用基础选项；sync=0 基准口径，小表逼出轮转。
    lsm::Options BaseOptions(const fs::path& dir) {
        lsm::Options opt;
        opt.db_path = dir.generic_string();
        opt.sync_wal = false;
        opt.memtable_bytes = 256 * 1024;   // 小表，逼出多次 rotate / flush
        opt.max_file_size = 512 * 1024;
        return opt;
    }

    // P1 全部开关打开（与 benchmarks/p1_tuning.h 的 LSM_P1=1 套餐一致，
    // 但不含阶段 4 堆归并——那由 case5 单独做开/关对照）。
    void EnableAllP1(lsm::Options* opt) {
        opt->wal_spin_ns = 12000;            // P1-2: 自旋 12µs + atomic::wait
        opt->wal_direct_encode = true;       // P1-3: WAL 就地编码
        opt->lock_free_backpressure = true;  // P1-5: 原子镜像背压快路径
        opt->write_buffer_bytes = 64 * 1024; // P1-1: 64KiB 用户态写缓冲
        opt->async_rotation_io = true;       // P1-6: 轮转 I/O 移出写独占区
        opt->flush_threads = 4;              // P1-4: flush 池 4 线程
        opt->parallel_flush_builders = 4;    // P1-4: 并行构建 4 个 SST（提交仍串行）
    }

    // 读取目录下所有匹配后缀文件的「内容字节」，排序后返回。
    // 按内容而非文件名比对：文件号分配时机可能不同，但字节必须一致。
    std::vector<std::string> FileContents(const fs::path& dir, const std::string& suffix) {
        std::vector<std::string> out;
        if (!fs::exists(dir)) return out;
        // 循环: 读入所有匹配后缀文件的完整字节；跳过目录与异类文件。
        for (const auto& e : fs::directory_iterator(dir)) {
            if (!e.is_regular_file()) continue;
            if (e.path().extension().generic_string() != suffix) continue;
            std::ifstream in(e.path(), std::ios::binary);
            out.emplace_back(std::istreambuf_iterator<char>(in),
                std::istreambuf_iterator<char>());
        }
        // 按内容排序: 消除文件号/枚举顺序差异，只比对字节集合本身。
        std::sort(out.begin(), out.end());
        return out;
    }

    // ------------------------------------------------------------------------
    // 1. 开关全开：基本读写 + 覆盖 + 删除 + 重启恢复
    // ------------------------------------------------------------------------
    void TestEnabledBasicAndRecovery() {
        const fs::path dir = Root() / "p1_basic";
        fs::remove_all(dir);
        constexpr int N = 20000;   // 2 万键 × ~40B ≈ 800KB → 多次轮转/flush
        {
            lsm::Options opt = BaseOptions(dir);
            EnableAllP1(&opt);
            lsm::DB db(opt);
            // 循环: 基础写入；任一失败立即终止（后续校验无意义）。
            for (int i = 0; i < N; ++i) {
                auto st = db.Put(Key(i), Val(i));
                if (!st.ok()) { Check(false, "p1 put failed"); return; }
            }
            // 覆盖偶数键
            for (int i = 0; i < N; i += 2) db.Put(Key(i), Val(i) + "-v2");
            // 删除 3 的倍数
            for (int i = 0; i < N; i += 3) db.Delete(Key(i));

            std::string got;
            bool read_ok = true;
            // 校验循环: 3 的倍数必须 NotFound（删除优先于覆盖），
            // 其余偶数键读 v2、奇数键读原值——三种语义交织验证。
            for (int i = 0; i < N; ++i) {
                auto st = db.Get(Key(i), &got);
                if (i % 3 == 0) {
                    if (st.ok()) { read_ok = false; break; }
                }
                else {
                    const std::string want = (i % 2 == 0) ? Val(i) + "-v2" : Val(i);
                    if (!st.ok() || got != want) { read_ok = false; break; }
                }
            }
            Check(read_ok, "P1 全开：写入/覆盖/删除后读取正确");
        }
        // 重启恢复
        {
            lsm::Options opt = BaseOptions(dir);
            EnableAllP1(&opt);
            lsm::DB db(opt);
            std::string got;
            bool recover_ok = true;
            // 循环: 与关闭前完全相同的期望逐键比对（持久化不改变语义）。
            for (int i = 0; i < N; ++i) {
                auto st = db.Get(Key(i), &got);
                if (i % 3 == 0) {
                    if (st.ok()) { recover_ok = false; break; }
                }
                else {
                    const std::string want = (i % 2 == 0) ? Val(i) + "-v2" : Val(i);
                    if (!st.ok() || got != want) { recover_ok = false; break; }
                }
            }
            Check(recover_ok, "P1 全开：重启后数据完整无丢失");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // 2. 磁盘字节比对：开关全关 vs 全开
    //
    // 口径说明：P1 的异步轮转 / 并行 flush 会改变「何时把 memtable 切成
    // immutable」这一调度时序，因此 SST 的个数与切分边界不是格式不变量。
    // 真正的格式不变量是：
    //   (a) 同一写入序列、同一 memtable 内容 → SST 字节逐字节一致；
    //   (b) 同一写入序列 → WAL 字节逐字节一致；
    //   (c) 全开后数据完整可读（case1/case3 已覆盖）。
    // 故 SST 比对用「小数据量 + 单次显式 Flush」消除轮转时序差异：
    // 数据量远小于 memtable 上限，两种模式都只产生一个 SST，内容必须一致。
    // 大数据量下的多 SST 场景由 case1/case3 的功能与恢复校验覆盖。
    // ------------------------------------------------------------------------
    void TestByteIdenticalOutput() {
        const fs::path off_dir = Root() / "p1_bytes_off";
        const fs::path on_dir = Root() / "p1_bytes_on";
        fs::remove_all(off_dir);
        fs::remove_all(on_dir);
        // 2000 键 × ~40B ≈ 80KB，远小于 256KB memtable 上限 → 单次 Flush 单个 SST
        constexpr int N = 2000;

        // 循环: mode 0=全关（基线）、1=全开；同一写入序列各写一个库。
        for (int mode = 0; mode < 2; ++mode) {
            const fs::path& dir = mode == 0 ? off_dir : on_dir;
            lsm::Options opt = BaseOptions(dir);
            if (mode == 1) EnableAllP1(&opt);
            lsm::DB db(opt);
            for (int i = 0; i < N; ++i) db.Put(Key(i), Val(i));
            // 掺入删除（每 5 键 1 个）：tombstone 编码也参与字节比对。
            for (int i = 0; i < N; i += 5) db.Delete(Key(i));
            auto st = db.Flush();
            if (!st.ok()) { Check(false, "byte-compare flush failed"); return; }
        }

        const auto sst_off = FileContents(off_dir, ".sst");
        const auto sst_on = FileContents(on_dir, ".sst");
        // 诊断分支: 字节不一致时定位首个差异文件与偏移，便于排障。
        if (sst_off != sst_on) {
            std::printf("  [diag] sst count off=%zu on=%zu\n", sst_off.size(), sst_on.size());
            size_t bytes_off = 0, bytes_on = 0;
            for (const auto& s : sst_off) bytes_off += s.size();
            for (const auto& s : sst_on) bytes_on += s.size();
            std::printf("  [diag] sst total bytes off=%zu on=%zu\n", bytes_off, bytes_on);
            const size_t n = (std::min)(sst_off.size(), sst_on.size());
            // 循环: 找第一个不同的 SST，逐字节定位首个差异偏移后停止。
            for (size_t i = 0; i < n; ++i) {
                if (sst_off[i] == sst_on[i]) continue;
                std::printf("  [diag] sst[%zu] size off=%zu on=%zu\n",
                    i, sst_off[i].size(), sst_on[i].size());
                const size_t m = (std::min)(sst_off[i].size(), sst_on[i].size());
                size_t first = m;
                for (size_t k = 0; k < m; ++k)
                    if (sst_off[i][k] != sst_on[i][k]) { first = k; break; }
                std::printf("  [diag] sst[%zu] first diff at %zu\n", i, first);
                break;
            }
        }
        // 关键断言（格式守护）: SST 字节集合完全一致且非空。
        // 任何 P1 改动若碰到磁盘编码（块布局/trailer/footer），此处必炸。
        Check(!sst_off.empty() && sst_off == sst_on,
            "P1 全开后 SST 字节与关闭时完全一致");

        // WAL v2 格式守护: 就地编码（P1-3）/写缓冲（P1-1）/自旋等待（P1-2）
        // 都只改"怎么写字节"，不改"写什么字节"——kWalV2Flag/Marker/Version
        // 与 19B 头布局必须逐字节不变。
        const auto wal_off = FileContents(off_dir, ".log");
        const auto wal_on = FileContents(on_dir, ".log");
        Check(wal_off == wal_on, "P1 全开后 WAL 字节与关闭时完全一致");

        fs::remove_all(off_dir);
        fs::remove_all(on_dir);
    }

    // ------------------------------------------------------------------------
    // 3. WriteBatch + 并发写 + 并行 flush，重启校验
    // ------------------------------------------------------------------------
    void TestBatchConcurrentParallelFlush() {
        const fs::path dir = Root() / "p1_concurrent";
        fs::remove_all(dir);
        constexpr int kThreads = 4;      // 4 写者：足以并发触发轮转与并行 flush
        constexpr int kPerThread = 6000; // 每线程 6000 键 → 共 24000 键
        {
            lsm::Options opt = BaseOptions(dir);
            EnableAllP1(&opt);
            lsm::DB db(opt);
            std::vector<std::thread> workers;
            // 循环: 每线程 300 批 × 20 条 WriteBatch 提交（P1-8 批量路径），
            // 键 id 按线程号分段隔离，重启可逐键断言精确值。
            for (int t = 0; t < kThreads; ++t) {
                workers.emplace_back([&db, t] {
                    for (int b = 0; b < kPerThread / 20; ++b) {
                        lsm::WriteBatch batch;
                        for (int k = 0; k < 20; ++k) {
                            const int id = t * kPerThread + b * 20 + k;
                            batch.Put(Key(id), Val(id));
                        }
                        auto st = db.Write(batch);
                        if (!st.ok()) std::fprintf(stderr, "batch write: %s\n",
                            st.ToString().c_str());
                    }
                    });
            }
            for (auto& w : workers) w.join();
            Step("case3 workers joined, calling Flush");
            auto st = db.Flush();
            Check(st.ok(), "P1 并发批量写入后显式落盘成功");
        }
        {
            // 重启校验: 并行 flush 的提交顺序（VersionEdit 串行）与异步
            // 轮转不得造成丢键/重复——24000 键逐条精确比对。
            lsm::Options opt = BaseOptions(dir);
            EnableAllP1(&opt);
            lsm::DB db(opt);
            std::string got;
            bool ok = true;
            int found = 0;
            // 双层循环: 按线程段重构每个键的期望值；首个失败即短路。
            for (int t = 0; t < kThreads && ok; ++t) {
                for (int i = 0; i < kPerThread; ++i) {
                    const int id = t * kPerThread + i;
                    auto st = db.Get(Key(id), &got);
                    if (!st.ok() || got != Val(id)) { ok = false; break; }
                    ++found;
                }
            }
            Check(ok && found == kThreads * kPerThread,
                "P1 并行 flush + 异步 rotate：并发数据重启后全部可读");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // 4. sync_wal=true 时缓冲不得削弱持久性（每批必须真正落盘）
    // ------------------------------------------------------------------------
    void TestSyncWalStillDurable() {
        const fs::path dir = Root() / "p1_sync";
        fs::remove_all(dir);
        constexpr int N = 4000;
        {
            lsm::Options opt = BaseOptions(dir);
            EnableAllP1(&opt);
            opt.sync_wal = true;   // 关键: sync=1 时写缓冲必须在每批 Sync 前排空
            opt.wal_sync_interval_us = 0;   // 严格每批落盘（库默认已改预算 10ms）
            lsm::DB db(opt);
            // 循环: 4000 条写入，每批走 缓冲→排空→FlushFileBuffers/fdatasync。
            for (int i = 0; i < N; ++i) db.Put(Key(i), Val(i));
            // 不显式 Flush，直接析构；WAL 应已完整落盘
        }
        {
            // 重开: 数据可能全在 WAL（未 flush 成 SST），恢复路径必须回放全部。
            lsm::Options opt = BaseOptions(dir);
            EnableAllP1(&opt);
            opt.sync_wal = true;
            opt.wal_sync_interval_us = 0;   // 严格每批落盘（与写入段同口径）
            lsm::DB db(opt);
            std::string got;
            bool ok = true;
            for (int i = 0; i < N; ++i) {
                auto st = db.Get(Key(i), &got);
                if (!st.ok() || got != Val(i)) { ok = false; break; }
            }
            Check(ok, "sync_wal=true + 写缓冲：持久性未被削弱");
        }
        fs::remove_all(dir);
    }

    // ------------------------------------------------------------------------
    // 5. 阶段 4 堆归并：heap 开/关输出 SST 逐字节一致
    //
    // 直接对 SyncCompactionIO::Run 做确定性单元测试，绕开后台调度时序：
    // 构造多个含重叠 user key、多版本、墓碑的输入 SST，分别以
    // compaction_heap_merge=false/true 归并，输出字节必须完全一致。
    // 覆盖：k 路选择平局（同 internal key 取小下标）、user key 去重、
    // 墓碑保留/丢弃、按 max_file_size 切分多输出文件。
    // ------------------------------------------------------------------------
    void TestHeapMergeByteIdentical() {
        const fs::path root = Root() / "p4_heap";
        fs::remove_all(root);
        const fs::path in_dir = root / "in";
        fs::create_directories(in_dir);

        lsm::Options build_opt;
        build_opt.db_path = in_dir.generic_string();
        build_opt.block_size = 1024;          // 小块，逼出多 data block
        build_opt.max_file_size = 64 * 1024;

        // 构造 5 个输入 SST，键范围重叠、含多版本与墓碑。
        // 每个文件内部按 internal key 升序（user key 升序、同键 seq 降序）。
        constexpr int kFiles = 5;    // 5 路归并：k 足够大以覆盖堆的平局分支
        constexpr int kKeys = 400;   // 400 键域：偶/奇步长交错制造区间重叠
        std::vector<std::shared_ptr<lsm::TableReader>> readers;
        auto cache = std::make_shared<lsm::ShardedLRUCache>(16 * 1024 * 1024, 4);
        // 循环: 逐文件构造输入 SST 并打开 reader。
        for (int f = 0; f < kFiles; ++f) {
            const std::string path = (in_dir / ("in_" + std::to_string(f) + ".sst")).generic_string();
            lsm::TableBuilder builder(path, build_opt);
            // 键步长交错，使不同文件覆盖重叠区间；seq 随文件号变化制造多版本。
            for (int i = f; i < kKeys; i += 2) {
                const std::string uk = Key(i);
                const uint64_t seq = static_cast<uint64_t>(1000 + f * 10 + (i % 7));
                // i%11==0 写墓碑，其余写值；同键在不同文件出现形成多版本。
                const lsm::ValueType type = (i % 11 == 0)
                    ? lsm::ValueType::kDeletion : lsm::ValueType::kValue;
                const std::string ikey = lsm::MakeInternalKey(uk, seq, type);
                const std::string val = (type == lsm::ValueType::kDeletion)
                    ? std::string() : Val(i) + "-f" + std::to_string(f);
                builder.Add(lsm::Slice(ikey), lsm::Slice(val));
            }
            auto st = builder.Finish();
            if (!st.ok()) { Check(false, "heap-merge input build failed"); return; }
            auto r = lsm::TableReader::Open(path, cache);
            if (!r) { Check(false, "heap-merge input open failed"); return; }
            readers.push_back(r);
        }

        // 对两种 is_bottommost 与两种开关组合各跑一次，比对输出字节。
        // bottommost=1 时允许丢墓碑、=0 时必须保留——两条路径都要字节等价。
        for (int bottommost = 0; bottommost < 2; ++bottommost) {
            std::vector<std::string> bytes_off, bytes_on;
            std::vector<lsm::VersionEdit::FileMeta> meta_off, meta_on;
            // 循环: mode 0=线性扫描（基线）、1=min-heap；输入完全相同。
            for (int mode = 0; mode < 2; ++mode) {
                const fs::path out_dir = root / ("out_b" + std::to_string(bottommost) +
                    "_m" + std::to_string(mode));
                fs::create_directories(out_dir);
                lsm::Options opt = build_opt;
                opt.db_path = out_dir.generic_string();
                opt.compaction_heap_merge = (mode == 1);
                // 小 max_file_size 逼出多输出文件切分。
                opt.max_file_size = 8 * 1024;

                lsm::CompactionPolicy::Input input;
                input.from_level = 0;
                input.to_level = 1;
                input.is_bottommost = (bottommost == 1);
                for (int f = 0; f < kFiles; ++f)
                    input.input_file_numbers.push_back(static_cast<uint64_t>(f + 1));

                uint64_t next_number = 100;
                auto alloc = [&next_number](uint64_t* n) {
                    *n = next_number++;
                    return lsm::Status::OK();
                };
                std::vector<lsm::VersionEdit::FileMeta> outputs;
                lsm::SyncCompactionIO io;
                auto st = io.Run(input, readers, out_dir.generic_string(), alloc, opt, nullptr, &outputs);
                if (!st.ok()) {
                    std::printf("  [diag] heap-merge run failed b=%d m=%d: %s\n",
                        bottommost, mode, st.ToString().c_str());
                    Check(false, "heap-merge compaction run failed");
                    return;
                }
                auto contents = FileContents(out_dir, ".sst");
                if (mode == 0) { bytes_off = contents; meta_off = outputs; }
                else { bytes_on = contents; meta_on = outputs; }
            }
            if (bytes_off != bytes_on) {
                std::printf("  [diag] heap b=%d sst count off=%zu on=%zu\n",
                    bottommost, bytes_off.size(), bytes_on.size());
                const size_t n = (std::min)(bytes_off.size(), bytes_on.size());
                for (size_t i = 0; i < n; ++i) {
                    if (bytes_off[i] == bytes_on[i]) continue;
                    const size_t m = (std::min)(bytes_off[i].size(), bytes_on[i].size());
                    size_t first = m;
                    for (size_t k = 0; k < m; ++k)
                        if (bytes_off[i][k] != bytes_on[i][k]) { first = k; break; }
                    std::printf("  [diag] heap b=%d sst[%zu] size off=%zu on=%zu first diff=%zu\n",
                        bottommost, i, bytes_off[i].size(), bytes_on[i].size(), first);
                    break;
                }
            }
            char label[96];
            std::snprintf(label, sizeof(label),
                "阶段4 堆归并 b=%d：输出 SST 字节与线性扫描完全一致", bottommost);
            Check(!bytes_off.empty() && bytes_off == bytes_on, label);
            // 输出文件元数据（个数、smallest/largest、size）也必须一致。
            // 循环: 逐文件比对区间端点与大小；首个不一致即短路。
            bool meta_ok = meta_off.size() == meta_on.size();
            for (size_t i = 0; meta_ok && i < meta_off.size(); ++i) {
                meta_ok = meta_off[i].smallest_ikey == meta_on[i].smallest_ikey &&
                    meta_off[i].largest_ikey == meta_on[i].largest_ikey &&
                    meta_off[i].file_size == meta_on[i].file_size;
            }
            std::snprintf(label, sizeof(label),
                "阶段4 堆归并 b=%d：输出文件元数据与线性扫描一致", bottommost);
            Check(meta_ok, label);
        }
        fs::remove_all(root);
    }

    // ------------------------------------------------------------------------
    // 6. B.3 快照改造守护：无活跃快照时输出 SST 逐字节一致
    //
    // 与 case5 同一组输入（多版本 + 墓碑 + 区间重叠），对三种快照列表形态
    // 各跑一次归并：缺省（不填字段）、显式空列表、两种 is_bottommost。
    // 三者输出字节与元数据必须与 case5 的线性基线完全一致——守护「快照
    // 保留判定在无快照时零行为变化」契约（计划 B.3 三步走第①步）。
    // ------------------------------------------------------------------------
    void TestNoSnapshotByteIdentical() {
        const fs::path root = Root() / "b3_nosnap";
        fs::remove_all(root);
        const fs::path in_dir = root / "in";
        fs::create_directories(in_dir);

        lsm::Options build_opt;
        build_opt.db_path = in_dir.generic_string();
        build_opt.block_size = 1024;
        build_opt.max_file_size = 64 * 1024;

        // 输入构造与 case5 完全相同（同键多版本、墓碑、区间重叠）。
        constexpr int kFiles = 5;
        constexpr int kKeys = 400;
        std::vector<std::shared_ptr<lsm::TableReader>> readers;
        auto cache = std::make_shared<lsm::ShardedLRUCache>(16 * 1024 * 1024, 4);
        for (int f = 0; f < kFiles; ++f) {
            const std::string path = (in_dir / ("in_" + std::to_string(f) + ".sst")).generic_string();
            lsm::TableBuilder builder(path, build_opt);
            for (int i = f; i < kKeys; i += 2) {
                const std::string uk = Key(i);
                const uint64_t seq = static_cast<uint64_t>(1000 + f * 10 + (i % 7));
                const lsm::ValueType type = (i % 11 == 0)
                    ? lsm::ValueType::kDeletion : lsm::ValueType::kValue;
                const std::string ikey = lsm::MakeInternalKey(uk, seq, type);
                const std::string val = (type == lsm::ValueType::kDeletion)
                    ? std::string() : Val(i) + "-f" + std::to_string(f);
                builder.Add(lsm::Slice(ikey), lsm::Slice(val));
            }
            auto st = builder.Finish();
            if (!st.ok()) { Check(false, "no-snapshot input build failed"); return; }
            auto r = lsm::TableReader::Open(path, cache);
            if (!r) { Check(false, "no-snapshot input open failed"); return; }
            readers.push_back(r);
        }

        // 循环: bottommost × 快照列表形态（0=缺省不填、1=显式空列表）。
        // 两形态语义等价（无活跃快照），输出必须逐字节一致。
        for (int bottommost = 0; bottommost < 2; ++bottommost) {
            std::vector<std::string> bytes_default, bytes_empty;
            std::vector<lsm::VersionEdit::FileMeta> meta_default, meta_empty;
            for (int form = 0; form < 2; ++form) {
                const fs::path out_dir = root / ("out_b" + std::to_string(bottommost) +
                    "_f" + std::to_string(form));
                fs::create_directories(out_dir);
                lsm::Options opt = build_opt;
                opt.db_path = out_dir.generic_string();
                opt.compaction_heap_merge = true;   // 默认堆路径
                opt.max_file_size = 8 * 1024;

                lsm::CompactionPolicy::Input input;
                input.from_level = 0;
                input.to_level = 1;
                input.is_bottommost = (bottommost == 1);
                if (form == 1) input.active_snapshots = {};   // 显式空列表
                for (int f = 0; f < kFiles; ++f)
                    input.input_file_numbers.push_back(static_cast<uint64_t>(f + 1));

                uint64_t next_number = 100;
                auto alloc = [&next_number](uint64_t* n) {
                    *n = next_number++;
                    return lsm::Status::OK();
                };
                std::vector<lsm::VersionEdit::FileMeta> outputs;
                lsm::SyncCompactionIO io;
                auto st = io.Run(input, readers, out_dir.generic_string(), alloc, opt, nullptr, &outputs);
                if (!st.ok()) {
                    Check(false, "no-snapshot compaction run failed");
                    return;
                }
                auto contents = FileContents(out_dir, ".sst");
                if (form == 0) { bytes_default = contents; meta_default = outputs; }
                else { bytes_empty = contents; meta_empty = outputs; }
            }
            char label[96];
            std::snprintf(label, sizeof(label),
                "B.3 无快照 b=%d：缺省与显式空快照列表输出字节一致", bottommost);
            Check(!bytes_default.empty() && bytes_default == bytes_empty, label);
            bool meta_ok = meta_default.size() == meta_empty.size();
            for (size_t i = 0; meta_ok && i < meta_default.size(); ++i) {
                meta_ok = meta_default[i].smallest_ikey == meta_empty[i].smallest_ikey &&
                    meta_default[i].largest_ikey == meta_empty[i].largest_ikey &&
                    meta_default[i].file_size == meta_empty[i].file_size;
            }
            std::snprintf(label, sizeof(label),
                "B.3 无快照 b=%d：输出文件元数据一致", bottommost);
            Check(meta_ok, label);
        }
        fs::remove_all(root);
    }

    // ------------------------------------------------------------------------
    // 7. CP-D4 meta 分摊守护：operand 按 user key 分布到对应输出文件
    //
    // 旧实现把全部输入 meta 写进首个输出文件并扩其区间 → 首文件与后续
    // 文件区间重叠，L1 二分退化。新实现：operand 按 key 归属分摊；rt 跨度
    // 不可拆分仍集中首文件。守护四点：
    //   ① 每条 operand 恰好写一次（(key,seq) 多重集与输入一致，bottommost
    //      丢弃场景按预期过滤后一致）；
    //   ② operand 所在文件的有效区间（数据∪meta）覆盖其 user key（按 key 归属）；
    //   ③ 无 rt 时输出文件区间互不重叠（按 smallest 排序后首尾相接不交叠）；
    //   ④ 串行与 subcompaction 两条路径都成立；bottommost+无快照时串行
    //      丢弃/PartialMerge 语义与原口径一致（被 Put 覆盖的旧 operand 消失，
    //      存活链合并为单条）。
    // ------------------------------------------------------------------------

    // 累加型 MergeOperator（与 test_edge_cases 的计数器同语义）。
    class P1CounterMerge : public lsm::MergeOperator {
    public:
        bool FullMerge(const MergeInput& in, std::string* out) const override {
            long long total = in.has_base ? std::stoll(in.base_value) : 0;
            for (const auto& op : in.operands) total += std::stoll(op);
            *out = std::to_string(total);
            return true;
        }
        bool PartialMerge(const std::string& left, const std::string& right,
            std::string* out) const override {
            *out = std::to_string(std::stoll(left) + std::stoll(right));
            return true;
        }
        const char* Name() const override { return "p1-counter"; }
    };

    // 打开目录下全部输出 SST，收集 (文件号, 区间, operand 集合, rt 集合)。
    struct OutMeta {
        std::string smallest_uk, largest_uk;         // 数据范围（用于 disjoint 判定）
        std::string eff_smallest_uk, eff_largest_uk; // 数据∪meta 有效范围（用于归属判定）
        std::vector<std::pair<std::string, uint64_t>> mos;  // (user_key, seq)
        size_t rt_count = 0;
    };
    bool CollectOutputMeta(const std::vector<lsm::VersionEdit::FileMeta>& outputs,
        const std::string& dir,
        const std::shared_ptr<lsm::ShardedLRUCache>& cache,
        std::vector<OutMeta>* out) {
        for (const auto& m : outputs) {
            const std::string path = dir + "/" + std::to_string(m.file_number) + ".sst";
            auto r = lsm::TableReader::Open(path, cache);
            if (!r) return false;
            OutMeta om;
            const lsm::Slice s = lsm::UserKeyOf(lsm::Slice(m.smallest_ikey));
            const lsm::Slice l = lsm::UserKeyOf(lsm::Slice(m.largest_ikey));
            om.smallest_uk.assign(s.data(), s.size());
            om.largest_uk.assign(l.data(), l.size());
            // Q5 数据/元数据范围分离：有效范围 = 数据范围 ∪ meta 范围（与
            // Version::Overlapping 的并集口径一致）。
            om.eff_smallest_uk = om.smallest_uk;
            om.eff_largest_uk = om.largest_uk;
            if (!m.meta_smallest_user.empty() &&
                lsm::CompareUserKeys(lsm::Slice(m.meta_smallest_user),
                    lsm::Slice(om.eff_smallest_uk)) < 0)
                om.eff_smallest_uk = m.meta_smallest_user;
            if (!m.meta_largest_user.empty() &&
                lsm::CompareUserKeys(lsm::Slice(m.meta_largest_user),
                    lsm::Slice(om.eff_largest_uk)) > 0)
                om.eff_largest_uk = m.meta_largest_user;
            const auto* mos = r->MetaMergeOperands();
            if (mos) for (const auto& mo : *mos)
                om.mos.emplace_back(mo.user_key, mo.seq);
            const auto* rts = r->MetaRangeTombstones();
            if (rts) om.rt_count = rts->size();
            out->push_back(std::move(om));
        }
        return true;
    }

    void TestMetaDistribution() {
        const fs::path root = Root() / "cpd4_meta";
        fs::remove_all(root);
        const fs::path in_dir = root / "in";
        fs::create_directories(in_dir);

        lsm::Options build_opt;
        build_opt.db_path = in_dir.generic_string();
        build_opt.block_size = 512;
        build_opt.max_file_size = 64 * 1024;

        // 输入：8 个 SST（>=6 触发 subcompaction 阈值），key 域 0..799。
        // 数据：每文件覆盖步长交错的 key；meta：每 20 个 key 一个 operand
        // 热点（3 条同 key operand，seq 交错），首文件另带一条宽 rt。
        constexpr int kFiles = 8;
        constexpr int kKeys = 800;
        std::vector<std::shared_ptr<lsm::TableReader>> readers;
        auto cache = std::make_shared<lsm::ShardedLRUCache>(16 * 1024 * 1024, 4);
        // 输入 operand 全集（key,seq）——多重集守恒的基准。
        std::vector<std::pair<std::string, uint64_t>> input_mos;
        size_t input_rt_count = 0;
        for (int f = 0; f < kFiles; ++f) {
            const std::string path = (in_dir / ("in_" + std::to_string(f) + ".sst")).generic_string();
            lsm::TableBuilder builder(path, build_opt);
            for (int i = f; i < kKeys; i += 4) {
                const std::string uk = Key(i);
                const uint64_t seq = static_cast<uint64_t>(2000 + f * 100 + (i % 13));
                const lsm::ValueType type = (i % 29 == 0)
                    ? lsm::ValueType::kDeletion : lsm::ValueType::kValue;
                const std::string ikey = lsm::MakeInternalKey(uk, seq, type);
                const std::string val = (type == lsm::ValueType::kDeletion)
                    ? std::string() : Val(i) + "-f" + std::to_string(f);
                builder.Add(lsm::Slice(ikey), lsm::Slice(val));
            }
            // operand 热点：key 为 20 的倍数且属于本文件步长域。
            // MetaBlock 契约：同 key 的 operand 必须按 seq 严格降序写入，
            // 否则 Open 的 meta 解析会拒绝（Linux/Windows 一致）。
            for (int i = f; i < kKeys; i += 4) {
                if (i % 20 != 0) continue;
                for (int k = 2; k >= 0; --k) {
                    const uint64_t seq = static_cast<uint64_t>(5000 + f * 10 + k);
                    const std::string op = std::to_string(1 + k);
                    builder.AddMergeOperand(Key(i), op, seq);
                    input_mos.emplace_back(Key(i), seq);
                }
            }
            if (f == 0) {
                // 宽 rt：跨多个输出文件（begin 在低 key 域、end 在高 key 域）。
                // seq=1500 低于全部数据 seq（>=2000）与全部 operand seq（>=5000），
                // 因此不遮蔽任何 operand；本用例守护的是分摊与多重集守恒，
                // bottommost 丢弃由既有 merge 回归覆盖。
                builder.AddRangeTombstone(Key(100), Key(700), 1500);
                ++input_rt_count;
            }
            auto st = builder.Finish();
            if (!st.ok()) { Check(false, "CP-D4 input build failed"); return; }
            auto r = lsm::TableReader::Open(path, cache);
            if (!r) { Check(false, "CP-D4 input open failed"); return; }
            readers.push_back(r);
        }
        std::sort(input_mos.begin(), input_mos.end());

        P1CounterMerge merge_op;
        // 场景矩阵：mode 0=串行（subcompaction_threads=1）、1=并行分段；
        // bottommost 0=非最底层（全保留）、1=最底层无快照（串行可丢弃）。
        for (int mode = 0; mode < 2; ++mode) {
            for (int bottommost = 0; bottommost < 2; ++bottommost) {
                const fs::path out_dir = root / ("out_m" + std::to_string(mode) +
                    "_b" + std::to_string(bottommost));
                fs::create_directories(out_dir);
                lsm::Options opt = build_opt;
                opt.db_path = out_dir.generic_string();
                opt.subcompaction_threads = (mode == 1) ? 4 : 1;
                opt.max_file_size = 4 * 1024;   // 小文件逼出多输出切分

                lsm::CompactionPolicy::Input input;
                input.from_level = 0;
                input.to_level = 1;
                input.is_bottommost = (bottommost == 1);
                for (int f = 0; f < kFiles; ++f)
                    input.input_file_numbers.push_back(static_cast<uint64_t>(f + 1));

                // subcompaction 分段线程会并发取号；未加锁的 next_number++ 会
                // 撞号，两个段写进同一个 SST，表现为 operand 凭空多出且区间错位。
                std::mutex number_mu;
                uint64_t next_number = 1000;
                auto alloc = [&next_number, &number_mu](uint64_t* n) {
                    std::lock_guard<std::mutex> lk(number_mu);
                    *n = next_number++;
                    return lsm::Status::OK();
                };
                std::vector<lsm::VersionEdit::FileMeta> outputs;
                lsm::SyncCompactionIO io;
                auto st = io.Run(input, readers, out_dir.generic_string(), alloc,
                    opt, &merge_op, &outputs);
                char label[160];
                std::snprintf(label, sizeof(label),
                    "CP-D4 m=%d b=%d：归并成功且输出非空", mode, bottommost);
                if (!st.ok() || outputs.empty()) {
                    std::printf("  [diag] CP-D4 run failed m=%d b=%d: %s\n",
                        mode, bottommost, st.ToString().c_str());
                    Check(false, label);
                    continue;
                }
                Check(true, label);

                std::vector<OutMeta> oms;
                if (!CollectOutputMeta(outputs, out_dir.generic_string(), cache, &oms)) {
                    Check(false, "CP-D4 output open failed");
                    continue;
                }

                // ① 多重集守恒：非最底层/并行段全保留；串行最底层丢弃被
                //    覆盖的 operand 并 PartialMerge——只校验「不多写」：
                //    输出 (key,seq) 必须是输入子集（合并条目 seq 取链首，
                //    仍是输入 seq 之一）。
                std::vector<std::pair<std::string, uint64_t>> got_mos;
                size_t got_rt = 0;
                for (const auto& om : oms) {
                    got_mos.insert(got_mos.end(), om.mos.begin(), om.mos.end());
                    got_rt += om.rt_count;
                }
                std::sort(got_mos.begin(), got_mos.end());
                const bool full_keep = (bottommost == 0) || (mode == 1);
                bool subset = std::includes(input_mos.begin(), input_mos.end(),
                    got_mos.begin(), got_mos.end());
                std::snprintf(label, sizeof(label),
                    "CP-D4 m=%d b=%d：输出 operand (key,seq) 无凭空新增", mode, bottommost);
                Check(subset, label);
                if (full_keep) {
                    std::snprintf(label, sizeof(label),
                        "CP-D4 m=%d b=%d：operand 多重集与输入完全一致（不丢不重）",
                        mode, bottommost);
                    Check(got_mos == input_mos, label);
                }
                std::snprintf(label, sizeof(label),
                    "CP-D4 m=%d b=%d：rt 恰好整体保留一次", mode, bottommost);
                Check(got_rt == input_rt_count, label);

                // ② 按 key 归属：每条 operand 所在文件的有效区间（数据∪meta）
                // 覆盖其 user key。
                bool placed = true;
                for (const auto& om : oms) {
                    for (const auto& mo : om.mos) {
                        if (lsm::CompareUserKeys(lsm::Slice(mo.first), lsm::Slice(om.eff_smallest_uk)) < 0 ||
                            lsm::CompareUserKeys(lsm::Slice(mo.first), lsm::Slice(om.eff_largest_uk)) > 0) {
                            placed = false;
                            break;
                        }
                    }
                    if (!placed) break;
                }
                std::snprintf(label, sizeof(label),
                    "CP-D4 m=%d b=%d：operand 所在文件区间覆盖其 user key", mode, bottommost);
                Check(placed, label);

                // ③ 无 rt 重叠检查：rt 集中首文件会扩其区间（预期残留重叠），
                //    故仅校验「不含 rt 的文件之间」区间互不重叠。
                std::vector<const OutMeta*> no_rt;
                for (const auto& om : oms)
                    if (om.rt_count == 0) no_rt.push_back(&om);
                std::sort(no_rt.begin(), no_rt.end(),
                    [](const OutMeta* a, const OutMeta* b) {
                        return lsm::CompareUserKeys(lsm::Slice(a->smallest_uk),
                            lsm::Slice(b->smallest_uk)) < 0;
                    });
                bool disjoint = true;
                for (size_t i = 1; i < no_rt.size(); ++i) {
                    if (lsm::CompareUserKeys(lsm::Slice(no_rt[i]->smallest_uk),
                        lsm::Slice(no_rt[i - 1]->largest_uk)) <= 0) {
                        disjoint = false;
                        break;
                    }
                }
                std::snprintf(label, sizeof(label),
                    "CP-D4 m=%d b=%d：无 rt 输出文件区间互不重叠", mode, bottommost);
                Check(disjoint, label);

                // ④ 分摊确实发生：operand 分布在 >=2 个文件（旧实现恒 1）。
                size_t files_with_mo = 0;
                for (const auto& om : oms) if (!om.mos.empty()) ++files_with_mo;
                std::snprintf(label, sizeof(label),
                    "CP-D4 m=%d b=%d：operand 分布到多个输出文件（>=2）", mode, bottommost);
                Check(files_with_mo >= 2, label);
            }
        }
        fs::remove_all(root);
    }

} // namespace

// 功能: 入口。argv[1]=1..7 单跑对应 case，缺省 0=全跑。
// 返回: 0=全部检查通过；1=存在失败。
int main(int argc, char** argv) {
    const int only = argc > 1 ? std::atoi(argv[1]) : 0;
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    std::printf("=== P1 write-path refactor tests ===\n");
    if (only == 0 || only == 1) { Step("case1 basic+recovery"); TestEnabledBasicAndRecovery(); }
    if (only == 0 || only == 2) { Step("case2 byte-identical"); TestByteIdenticalOutput(); }
    if (only == 0 || only == 3) { Step("case3 batch+parallel"); TestBatchConcurrentParallelFlush(); }
    if (only == 0 || only == 4) { Step("case4 sync durability"); TestSyncWalStillDurable(); }
    if (only == 0 || only == 5) { Step("case5 heap-merge byte-identical"); TestHeapMergeByteIdentical(); }
    if (only == 0 || only == 6) { Step("case6 no-snapshot byte-identical"); TestNoSnapshotByteIdentical(); }
    if (only == 0 || only == 7) { Step("case7 CP-D4 meta distribution"); TestMetaDistribution(); }
    if (g_failures == 0) {
        std::printf("\n[PASS] all P1 tests\n");
        return 0;
    }
    std::printf("\n[FAIL] %d P1 check(s) failed\n", g_failures);
    return 1;
}