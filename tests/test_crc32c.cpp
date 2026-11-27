// ============================================================================
// 文件: tests/test_crc32c.cpp
// 模块: CRC32C 正确性测试（lsm_test_crc32c）
// 职责: 守护校验和实现的六条不变量——已知向量、软硬件一致性、
//       增量 Extend 等价、后端切换语义、并发计算安全、大缓冲分块。
//       CRC32C 是 WAL 记录与 SST 块 trailer 的完整性基础，算错一个字节
//       就会把坏数据当好消息（或把好消息误判损坏）。
//
// 设计要点:
//   - 独立参考实现 RefCRC32C（逐位查表）交叉验证，不依赖被测代码。
//   - 尺寸样本覆盖 0/1/…/4096 的对齐边界（硬件实现按 8B/流水线分块，
//     尾部处理最易出错）。
//   - 硬件不可用时自动跳过硬件相关断言（老 CPU 可移植）。
// 注意事项: 每个用例结束恢复 kAuto，避免污染后续默认分派。
// ============================================================================
#include <atomic>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "lsm/crc32c.h"

static int failures = 0;   // 失败断言计数（决定退出码）
// 轻量断言：失败打印条件与行号并计数，不中断用例。
#define CHECK(cond) do { \
    if (!(cond)) { std::fprintf(stderr, "FAIL: %s (line %d)\n", #cond, __LINE__); ++failures; } \
} while (0)

// 独立参考实现（用于交叉验证）
// 功能: 标准 CRC32C（Castagnoli 多项式 0x82F63B78 的反射形式）逐字节查表。
// 参数: init=前段 CRC（增量续算）; data/n=输入。 返回: 校验和。
// 注意: 查表只初始化一次；本测试先单线程调用建表，再多线程用被测实现。
static uint32_t RefCRC32C(uint32_t init, const char* data, size_t n) {
    static uint32_t table[256];
    static bool init_table = false;
    if (!init_table) {
        constexpr uint32_t poly = 0x82F63B78u;   // CRC32C 多项式（反射表示）
        // 循环: 对每个字节值预计算 8 位移位的余数（标准查表法建表）。
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k)
                c = (c & 1) ? (poly ^ (c >> 1)) : (c >> 1);
            table[i] = c;
        }
        init_table = true;
    }
    // 前后取反是 CRC32C 标准约定（与 SSE4.2 指令语义一致）。
    uint32_t crc = init ^ 0xFFFFFFFFu;
    for (size_t i = 0; i < n; ++i)
        crc = table[(crc ^ static_cast<uint8_t>(data[i])) & 0xFF] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFu;
}

// 验证意图: RFC 3720 附录 B 的标准测试向量——空串、"123456789"、
// 单零字节。任何实现（软/硬）都必须命中这些公认值。
static void TestKnownVectors() {
    CHECK(lsm::CRC32C::Compute("", 0) == 0x00000000u);
    CHECK(lsm::CRC32C::Compute("123456789", 9) == 0xE3069283u);
    const char zero = 0;
    CHECK(lsm::CRC32C::Compute(&zero, 1) == 0x527D5351u);
}

// 验证意图: 软件查表、SSE4.2 硬件、独立参考三方结果必须逐尺寸一致。
// 尺寸集覆盖 8/16/32/64B 对齐边界±1——硬件流水线分块的尾部处理最易错。
static void TestSoftwareHardwareConsistency() {
    // 老 CPU 无 SSE4.2: 跳过（可移植性要求，不算失败）。
    if (!lsm::CRC32C::HardwareAvailable()) {
        std::printf("  (hardware not available, skipping consistency check)\n");
        return;
    }
    std::mt19937_64 rng(0xdeadbeef);   // 固定种子可复现
    std::vector<size_t> sizes = {0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33,
                                 63, 64, 65, 100, 255, 256, 257, 1023, 1024, 4095, 4096};
    // 循环: 每个尺寸生成随机数据，三方比对。
    for (size_t n : sizes) {
        std::string data(n, '\0');
        for (size_t i = 0; i < n; ++i) data[i] = static_cast<char>(rng() & 0xFF);

        lsm::CRC32C::Configure(lsm::CRC32C::Backend::kSoftware);
        uint32_t sw = lsm::CRC32C::Compute(data.data(), n);

        lsm::CRC32C::Configure(lsm::CRC32C::Backend::kHardware);
        uint32_t hw = lsm::CRC32C::Compute(data.data(), n);

        CHECK(sw == hw);
        CHECK(sw == RefCRC32C(0, data.data(), n));
    }
    lsm::CRC32C::Configure(lsm::CRC32C::Backend::kAuto);
}

// 验证意图: 分段 Extend 续算 == 一次性 Compute == 参考实现。
// 守护增量接口的结合律（WAL 组提交按批续算校验和依赖此性质）。
static void TestExtendIncremental() {
    std::mt19937_64 rng(42);
    std::vector<size_t> parts = {8, 16, 7, 100, 1024, 3, 64};   // 非对齐分段
    std::string full;
    // 循环: 拼接随机分段成完整缓冲。
    for (size_t s : parts) {
        std::string p(s, '\0');
        for (size_t i = 0; i < s; ++i) p[i] = static_cast<char>(rng() & 0xFF);
        full += p;
    }

    uint32_t one = lsm::CRC32C::Compute(full.data(), full.size());
    uint32_t inc = 0;
    size_t off = 0;
    // 循环: 按同样分段逐段 Extend，结果必须与一次性计算相同。
    for (size_t s : parts) {
        inc = lsm::CRC32C::Extend(inc, full.data() + off, s);
        off += s;
    }
    CHECK(one == inc);
    CHECK(one == RefCRC32C(0, full.data(), full.size()));
}

// 验证意图: Configure 切换后端后名称与结果都正确；
// 关键分支: 无硬件时强制 kHardware 必须静默回退 software（可移植契约）。
static void TestBackendSwitch() {
    const char* msg = "backend switch test";
    size_t len = std::strlen(msg);

    lsm::CRC32C::Configure(lsm::CRC32C::Backend::kSoftware);
    CHECK(lsm::CRC32C::EffectiveBackendName() == "software");
    uint32_t sw = lsm::CRC32C::Compute(msg, len);

    lsm::CRC32C::Configure(lsm::CRC32C::Backend::kAuto);
    CHECK(sw == lsm::CRC32C::Compute(msg, len));

    // 分支: 有硬件 → 名称 hardware-sse4.2 且结果一致；
    //       无硬件 → 请求硬件也回退 software（不报错、不崩溃）。
    if (lsm::CRC32C::HardwareAvailable()) {
        lsm::CRC32C::Configure(lsm::CRC32C::Backend::kHardware);
        CHECK(lsm::CRC32C::EffectiveBackendName() == "hardware-sse4.2");
        CHECK(sw == lsm::CRC32C::Compute(msg, len));
    } else {
        lsm::CRC32C::Configure(lsm::CRC32C::Backend::kHardware);
        CHECK(lsm::CRC32C::EffectiveBackendName() == "software");
    }
    lsm::CRC32C::Configure(lsm::CRC32C::Backend::kAuto);
}

// 验证意图: 8 线程并发 Compute 同一数据 5000 次结果恒定——
// 分派/实现无共享可变状态（线程安全契约，WAL/SST 多线程都要算 CRC）。
static void TestConcurrentCompute() {
    constexpr int T = 8, ITER = 5000;
    std::string data(4096, '\0');
    for (size_t i = 0; i < data.size(); ++i)
        data[i] = static_cast<char>(i * 31 + 7);

    uint32_t expected = RefCRC32C(0, data.data(), data.size());
    std::atomic<int> mismatches{0};

    std::vector<std::thread> ts;
    // 循环: 每线程重复计算并与参考值比对，任何不一致计数。
    for (int t = 0; t < T; ++t)
        ts.emplace_back([&] {
            for (int i = 0; i < ITER; ++i) {
                uint32_t v = lsm::CRC32C::Compute(data.data(), data.size());
                if (v != expected) mismatches.fetch_add(1);
            }
        });
    for (auto& th : ts) th.join();
    CHECK(mismatches.load() == 0);
}

// 验证意图: 1MiB 大缓冲一次性计算与奇数尺寸分块 Extend 都等于参考值——
// 覆盖硬件实现的长流水线与跨界进位路径。
static void TestLargeBuffer() {
    constexpr size_t SZ = 1u * 1024 * 1024;
    std::string big(SZ, '\0');
    std::mt19937_64 rng(7);
    // 循环: 8 字节步长填随机数据。
    for (size_t i = 0; i < SZ; i += 8) {
        uint64_t v = rng();
        std::memcpy(big.data() + i, &v, 8);
    }

    uint32_t expected = RefCRC32C(0, big.data(), SZ);
    CHECK(lsm::CRC32C::Compute(big.data(), SZ) == expected);

    uint32_t crc = 0;
    constexpr size_t CHUNK = 13 * 1024 + 7;   // 非对齐块尺寸：逼出尾部处理
    size_t off = 0;
    // 循环: 按 CHUNK 分块续算到缓冲末尾（末块不足 CHUNK）。
    while (off < SZ) {
        size_t n = std::min(CHUNK, SZ - off);
        crc = lsm::CRC32C::Extend(crc, big.data() + off, n);
        off += n;
    }
    CHECK(crc == expected);
}

// 功能: 套件入口。顺序跑 6 组检查；返回 0=全过，1=有失败。
int main() {
    std::printf("=== CRC32C SSE4.2 tests ===\n");
    std::printf("  Hardware available: %s\n",
                lsm::CRC32C::HardwareAvailable() ? "yes" : "no");
    std::printf("  Effective backend:  %s\n",
                lsm::CRC32C::EffectiveBackendName().c_str());

    std::printf("[1] Known vectors\n");          TestKnownVectors();
    std::printf("[2] SW/HW consistency\n");      TestSoftwareHardwareConsistency();
    std::printf("[3] Extend incremental\n");     TestExtendIncremental();
    std::printf("[4] Backend switch\n");         TestBackendSwitch();
    std::printf("[5] Concurrent compute\n");     TestConcurrentCompute();
    std::printf("[6] Large buffer\n");           TestLargeBuffer();

    if (failures == 0) { std::printf("\n[PASS] all tests\n"); return 0; }
    std::printf("\n[FAIL] %d checks failed\n", failures);
    return 1;
}
