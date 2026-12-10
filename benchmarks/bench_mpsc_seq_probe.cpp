// 临时：验证「带序号 tail」无空洞方案的前置条件。
// 1. atomic<TailPair>(16B) 是否 lock-free。
// 2. 16 线程并发 CAS 循环 Push，seq 是否连续、无重复、无空洞。
// 3. 与原 Push 的吞吐对比。
#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

struct Node { std::atomic<Node*> next{ nullptr }; };

struct alignas(16) TailPair {
    Node* node;
    uint64_t seq;
};

static std::atomic<TailPair> g_tail{ { new Node(), 0 } };

static uint64_t PushWithSeq(Node* n) {
    n->next.store(nullptr, std::memory_order_relaxed);
    TailPair old = g_tail.load(std::memory_order_relaxed);
    TailPair neu{ n, old.seq + 1 };
    while (!g_tail.compare_exchange_weak(old, neu, std::memory_order_acq_rel))
        neu.seq = old.seq + 1;
    old.node->next.store(n, std::memory_order_release);
    return neu.seq;
}

int main() {
    std::printf("is_lock_free=%d size=%zu\n", (int)g_tail.is_lock_free(), sizeof(TailPair));

    const int kThreads = 16;
    const int kPer = 200000;
    const uint64_t total = (uint64_t)kThreads * kPer;
    std::vector<uint64_t> seqs(total, 0);

    auto t0 = Clock::now();
    std::vector<std::thread> ts;
    for (int t = 0; t < kThreads; ++t) {
        ts.emplace_back([&, t] {
            for (int i = 0; i < kPer; ++i) {
                auto* n = new Node();
                seqs[(size_t)t * kPer + i] = PushWithSeq(n);
            }
        });
    }
    for (auto& th : ts) th.join();
    double dt = std::chrono::duration<double>(Clock::now() - t0).count();
    std::printf("[CAS-push] %.3fs = %.1f M push/s\n", dt, total / dt / 1e6);

    // 验证 seq 连续：1..total 各恰好一次。
    std::vector<int> seen(total + 1, 0);
    bool ok = true;
    for (auto s : seqs) {
        if (s == 0 || s > total) { ok = false; break; }
        seen[s]++;
    }
    for (uint64_t i = 1; i <= total; ++i) {
        if (seen[i] != 1) {
            ok = false;
            std::printf("seq %llu 出现 %d 次\n", (unsigned long long)i, seen[i]);
            if (i > 5) break;
        }
    }
    std::printf("seq 连续性: %s（1..%llu 各恰好一次，无空洞无重复）\n",
        ok ? "PASS" : "FAIL", (unsigned long long)total);
    return ok ? 0 : 1;
}
