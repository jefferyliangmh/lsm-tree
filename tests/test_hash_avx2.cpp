// ============================================================================
// 文件: tests/test_hash_avx2.cpp
// 模块: BloomHash AVX2 正确性测试（lsm_test_hash_avx2）
// 职责: 守护 Bloom 哈希与 filter 的六条不变量——标量/AVX2 逐字节一致、
//       批量与单键等价、Bloom 无假阴性且假阳性率受控、Add 与 AddBatch
//       产出相同、并发哈希安全、后端切换与回退语义。
//       哈希不一致会导致 filter 查询漏判（假阴性=读丢数据），
//       因此 SIMD 加速必须以"结果逐位相同"为前提。
//
// 设计要点:
//   - 尺寸样本覆盖 16/32/64B 对齐边界±1（AVX2 按 32B 向量分块）。
//   - AVX2 不可用时跳过硬件断言并验证强制请求回退标量（可移植契约）。
//   - 每个用例结束恢复 kAuto。
// 注意事项: 下方保留了一段被注释的旧版 TestBloomFilter（历史版本，
//           因 storage 未 reserve 存在 Slice 悬垂隐患，现行版已修复）。
// ============================================================================
#include <atomic>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "lsm/bloom.h"
#include "lsm/hash_avx2.h"

static int failures = 0;   // 失败断言计数（决定退出码）
// 轻量断言：失败打印条件与行号并计数，不中断用例。
#define CHECK(cond) do { \
    if (!(cond)) { std::fprintf(stderr, "FAIL: %s (line %d)\n", #cond, __LINE__); ++failures; } \
} while (0)

// 验证意图: 同一数据标量与 AVX2 哈希逐位一致（含空串与各对齐边界）。
static void TestScalarAVX2Consistency() {
    // 老 CPU 无 AVX2: 跳过（可移植性要求）。
    if (!lsm::BloomHash::AVX2Available()) {
        std::printf("  (AVX2 not available, skipping)\n");
        return;
    }
    std::mt19937_64 rng(0xdeadbeef);   // 固定种子可复现
    std::vector<size_t> sizes = {0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 17, 31, 32, 33,
                                 63, 64, 65, 100, 255, 256, 1000, 4096};
    // 循环: 每个尺寸随机数据，两后端 HashOne 结果必须相等。
    for (size_t n : sizes) {
        std::string data(n, '\0');
        for (size_t i = 0; i < n; ++i) data[i] = static_cast<char>(rng() & 0xFF);

        lsm::BloomHash::Configure(lsm::BloomHash::Backend::kSoftware);
        uint64_t sw = lsm::BloomHash::HashOne(data.data(), n);

        lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAVX2);
        uint64_t hw = lsm::BloomHash::HashOne(data.data(), n);

        CHECK(sw == hw);
    }
    lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAuto);
}

// 验证意图: HashBatch 与逐键 HashOne 结果一致（软件与 AVX2 两路），
// 且 AVX2 批量 == 软件批量。守护批量接口的 4 路交错不改变单键语义。
static void TestBatchVsSingle() {
    std::mt19937_64 rng(42);
    constexpr size_t N = 100;   // 100 键：非 4 的倍数，覆盖批量尾部散键
    std::vector<std::string> keys(N);
    // 循环: 生成 0..63 字节变长随机键（含空键）。
    for (auto& k : keys) {
        size_t len = rng() % 64;
        k.resize(len);
        for (size_t i = 0; i < len; ++i) k[i] = static_cast<char>(rng() & 0xFF);
    }

    std::vector<const char*> ptrs(N);
    std::vector<size_t> lens(N);
    for (size_t i = 0; i < N; ++i) {
        ptrs[i] = keys[i].data();
        lens[i] = keys[i].size();
    }
    std::vector<uint64_t> batch(N);

    // 软件批量 vs 软件单键。
    lsm::BloomHash::Configure(lsm::BloomHash::Backend::kSoftware);
    lsm::BloomHash::HashBatch(ptrs.data(), lens.data(), N, batch.data());
    for (size_t i = 0; i < N; ++i)
        CHECK(batch[i] == lsm::BloomHash::HashOne(keys[i].data(), keys[i].size()));

    // 分支: 有 AVX2 时再验 AVX2 批量 == 软件批量。
    if (lsm::BloomHash::AVX2Available()) {
        lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAVX2);
        std::vector<uint64_t> avx(N);
        lsm::BloomHash::HashBatch(ptrs.data(), lens.data(), N, avx.data());
        for (size_t i = 0; i < N; ++i)
            CHECK(avx[i] == batch[i]);
    }
    lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAuto);
}

//static void TestBloomFilter() {
//    lsm::BloomBuilder b(10);
//    std::vector<std::string> storage;
//    std::vector<lsm::Slice> keys;
//
//    for (int i = 0; i < 1000; ++i) {
//        storage.push_back("key_" + std::to_string(i));
//        keys.push_back(lsm::Slice(storage.back()));
//    }
//    b.AddBatch(keys);
//    std::string data = b.Finish();
//
//    lsm::BloomFilter filter(data);
//
//    // 无假阴性
//    for (auto& s : storage)
//        CHECK(filter.MightContain(lsm::Slice(s)));
//
//    // 假阳性率
//    int fp = 0;
//    for (int i = 0; i < 1000; ++i) {
//        std::string m = "missing_" + std::to_string(i);
//        if (filter.MightContain(lsm::Slice(m))) ++fp;
//    }
//    std::printf("  Bloom false positives: %d/1000 (%.1f%%)\n", fp, fp / 10.0);
//    CHECK(fp < 50);
//}

// 验证意图: 10 bits/key 的标准 Bloom——1000 个已插入键零假阴性
//（假阴性=读路径丢数据，绝对禁止）；1000 个未插入键假阳性 <5%
//（理论 FPR≈1%，留裕量防随机波动误报）。
static void TestBloomFilter() {
    lsm::BloomBuilder b(10);
    std::vector<std::string> storage;
    storage.reserve(1000);          // ★ 关键：预分配，永不 reallocate
    std::vector<lsm::Slice> keys;
    keys.reserve(1000);

    // 循环: 建键并记录 Slice（reserve 保证底层字符串地址稳定不悬垂）。
    for (int i = 0; i < 1000; ++i) {
        storage.push_back("key_" + std::to_string(i));
        keys.push_back(lsm::Slice(storage.back()));
    }
    b.AddBatch(keys);
    std::string data = b.Finish();

    lsm::BloomFilter filter(data);

    // 循环: 已插入键必须全部命中（无假阴性硬约束）。
    int false_neg = 0;
    for (auto& s : storage)
        if (!filter.MightContain(lsm::Slice(s))) ++false_neg;
    CHECK(false_neg == 0);          // 无假阴性

    // 循环: 未插入键统计假阳性率（<50/1000 即 <5%）。
    int fp = 0;
    for (int i = 0; i < 1000; ++i) {
        std::string m = "missing_" + std::to_string(i);
        if (filter.MightContain(lsm::Slice(m))) ++fp;
    }
    std::printf("  Bloom false positives: %d/1000 (%.1f%%)\n", fp, fp / 10.0);
    CHECK(fp < 50);
}

// 验证意图: 逐键 Add 与批量 AddBatch 产出的 filter 字节完全一致——
// 批量哈希路径（含 AVX2）不得改变磁盘上的 Bloom 编码。
static void TestAddVsAddBatch() {
    std::vector<std::string> storage;
    for (int i = 0; i < 200; ++i) storage.push_back("k" + std::to_string(i));

    lsm::BloomBuilder b1(10);
    for (auto& s : storage) b1.Add(lsm::Slice(s));

    lsm::BloomBuilder b2(10);
    std::vector<lsm::Slice> slices;
    for (auto& s : storage) slices.push_back(lsm::Slice(s));
    b2.AddBatch(slices);

    CHECK(b1.Finish() == b2.Finish());
}

// 验证意图: 8 线程并发 HashOne 结果恒定（无共享可变状态，线程安全）。
static void TestConcurrentHash() {
    constexpr int T = 8, ITER = 5000;
    std::string data(128, 'x');
    for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i * 7);

    lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAuto);
    uint64_t expected = lsm::BloomHash::HashOne(data.data(), data.size());

    std::atomic<int> mismatches{0};
    std::vector<std::thread> ts;
    // 循环: 每线程重复计算并比对，任何不一致计数。
    for (int t = 0; t < T; ++t)
        ts.emplace_back([&] {
            for (int i = 0; i < ITER; ++i) {
                uint64_t v = lsm::BloomHash::HashOne(data.data(), data.size());
                if (v != expected) mismatches.fetch_add(1);
            }
        });
    for (auto& th : ts) th.join();
    CHECK(mismatches.load() == 0);
}

// 验证意图: 后端切换名称与结果正确；无 AVX2 时强制请求必须回退标量
//（可移植契约，与 CRC32C 同款语义）。
static void TestBackendSwitch() {
    const char* msg = "backend switch test";
    size_t len = std::strlen(msg);

    lsm::BloomHash::Configure(lsm::BloomHash::Backend::kSoftware);
    CHECK(lsm::BloomHash::EffectiveBackendName() == "software-scalar");
    uint64_t sw = lsm::BloomHash::HashOne(msg, len);

    lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAuto);
    CHECK(sw == lsm::BloomHash::HashOne(msg, len));

    // 分支: 有 AVX2 → avx2-4way 且结果一致；无 → 回退 software-scalar。
    if (lsm::BloomHash::AVX2Available()) {
        lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAVX2);
        CHECK(lsm::BloomHash::EffectiveBackendName() == "avx2-4way");
        CHECK(sw == lsm::BloomHash::HashOne(msg, len));
    } else {
        lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAVX2);
        CHECK(lsm::BloomHash::EffectiveBackendName() == "software-scalar");
    }
    lsm::BloomHash::Configure(lsm::BloomHash::Backend::kAuto);
}

// 功能: 套件入口。顺序跑 6 组检查；返回 0=全过，1=有失败。
int main() {
    std::printf("=== BloomHash AVX2 tests ===\n");
    std::printf("  AVX2 available: %s\n",
                lsm::BloomHash::AVX2Available() ? "yes" : "no");
    std::printf("  Effective backend: %s\n",
                lsm::BloomHash::EffectiveBackendName().c_str());

    std::printf("[1] Scalar/AVX2 consistency\n");  TestScalarAVX2Consistency();
    std::printf("[2] Batch vs single\n");          TestBatchVsSingle();
    std::printf("[3] Bloom filter\n");             TestBloomFilter();
    std::printf("[4] Add vs AddBatch\n");          TestAddVsAddBatch();
    std::printf("[5] Concurrent hash\n");          TestConcurrentHash();
    std::printf("[6] Backend switch\n");           TestBackendSwitch();

    if (failures == 0) { std::printf("\n[PASS] all tests\n"); return 0; }
    std::printf("\n[FAIL] %d checks failed\n", failures);
    return 1;
}
