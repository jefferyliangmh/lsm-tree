// ============================================================================
// 文件: include/lsm/mpsc_queue.h
// 模块: 多生产者单消费者无锁队列（MPSC）
// 职责: 提供 WAL 组提交改造用的批量队列——多生产者 CAS 入队，单消费者
//   批量 drain（一次取走整批），消除「每个写者抢一把全局锁 + 每批 1 条」
//   的组提交交接开销。
//
// 设计要点（带序号 tail，seq 分配顺序 = 入队顺序，无空洞）:
//   - tail 是 128 位原子 {节点指针, 入队序号}（port::Atomic128）。PushReserve
//     用 CAS 循环替换 tail 并返回「前驱 + 本节点入队序号」——序号在入队这一
//     原子步骤里分配，不存在「取号后、入队前」的间隙，队列里 seq 天然连续、
//     无空洞。
//   - 写者拿到序号后编码，编码完调 Link 链接（release 发布）；消费者
//     acquire 读到节点时 record 必已完成，无需排序、无需空洞等待。
//   - 128 位原子：x86-64 走 lock-free 特化（cmpxchg16b/SSE，port/atomic128.h），
//     CPUID CX16 不支持时自动回退 std::atomic 内部锁；ARM64 本轮回退内部锁。
//   - 伪共享: Node 用 alignas(64) 按缓存行对齐；head_/tail_ 分属消费者/生产者侧。
//   - 断链竞态: 生产者在「PushReserve」与「Link」之间有一瞬间隙，消费者遍历
//     到 nullptr 时须区分「真空」与「断链」，断链时 yield 等待前驱 next 被
//     store（与 Vyukov MPSC 同款处理）。
//   - 批量 drain: 消费者一次取走 [first, last] 整段，调用方只处理到 last
//     （不含 last->next），避免把「下一批」节点误吞。
// 线程安全: Push/PushReserve/Link 多线程安全；DrainAll 仅单消费者调用。
// ============================================================================
#pragma once
#include <atomic>
#include <limits>
#include <stdexcept>
#include <thread>
#include <utility>

// 只引入 128 位原子特化头（不经 port.h）——port.h 会连带 windows.h（DeleteFile
// 等宏），而本头经 wal.h → db.h 传递包含，会把宏带到 env.h 声明之前，导致
// FileSystem::DeleteFile 声明与调用处宏展开不一致（MSVC C2039）。
#include "port/atomic128.h"
#include "lsm/sequence_number.h"

namespace lsm {

    template <typename T>
    class MpscQueue {
    public:
        // 队列节点。缓存行对齐避免伪共享。
        struct alignas(64) Node {
            std::atomic<Node*> next{ nullptr };
            T value;
            Node() = default;
            explicit Node(T v) : value(std::move(v)) {}
        };

        // 带序号 tail 的原子载体：lo = 节点指针位型，hi = 入队序号。
        // tail_ 的 pack/unpack 辅助（保持 TailPair 语义）。
        static port::Uint128 PackTail(Node* node, uint64_t seq) {
            port::Uint128 v;
            v.lo = reinterpret_cast<uintptr_t>(node);
            v.hi = seq;
            return v;
        }
        static Node* UnpackNode(const port::Uint128& v) {
            return reinterpret_cast<Node*>(static_cast<uintptr_t>(v.lo));
        }

        MpscQueue() : head_(new Node()) {
            initial_dummy_ = head_;
            tail_.Store(PackTail(head_, 0), std::memory_order_relaxed);
        }

        // 只释放初始哨兵：DrainAll 后 head_ 会指向业务节点（由调用方的
        // 引用计数协议释放），此时 delete head_ 即双重释放（glibc 报
        // "corrupted double-linked list"，MSVC 堆不检测故 Windows 未暴露）。
        ~MpscQueue() { delete initial_dummy_; }

        // 批量入队预留的返回：前驱 + 批首序号。
        struct BatchTicket {
            Node* prev = nullptr;
            uint64_t first = 0;
        };

        // 入队预留（多线程安全）：CAS 循环替换 tail（{node, 旧序号+1}），
        // 返回前驱 + 本节点入队序号。序号分配顺序 = 入队顺序，天然连续无空洞。
        BatchTicket PushReserve(Node* node) {
            return PushReserveBatch(node, 1);
        }

        // 批量入队预留（多线程安全）：一次 CAS 把 tail 换成 {last, 旧序号+n}，
        // 原子地占用 [first, first+n) 连续序号段，批内不被其他写者穿插。
        // last 是批尾节点（批内链由调用方在编码后链接）。返回前驱 + 批首序号。
        // CAS 失败时 pause 退避：lock cmpxchg16b 高竞争下总线争抢，退避降低争抢。
        bool TryPushReserveBatch(Node* last, size_t n, BatchTicket* ticket,
            uint64_t* retry_count = nullptr) {
            if (retry_count) *retry_count = 0;
            if (!last || !ticket || n == 0) return false;
            last->next.store(nullptr, std::memory_order_relaxed);
            port::Uint128 old = tail_.Load(std::memory_order_relaxed);
            int spins = 0;
            constexpr uint64_t kMaxSequence = kMaxAssignableSequenceNumber;
            for (;;) {
                if (old.hi >= kMaxSequence ||
                    static_cast<uint64_t>(n) > kMaxSequence - old.hi) {
                    if (retry_count) *retry_count = static_cast<uint64_t>(spins);
                    return false;
                }
                port::Uint128 neu = PackTail(last, old.hi + static_cast<uint64_t>(n));
                if (tail_.CompareExchangeWeak(old, neu, std::memory_order_acq_rel)) {
                    *ticket = { UnpackNode(old), old.hi + 1 };
                    if (retry_count) *retry_count = static_cast<uint64_t>(spins);
                    return true;
                }
                if (++spins > 8) port::SpinRelax();
            }
        }

        BatchTicket PushReserveBatch(Node* last, size_t n) {
            BatchTicket ticket;
            if (!TryPushReserveBatch(last, n, &ticket))
                throw std::overflow_error("MPSC sequence space exhausted");
            return ticket;
        }

        // 链接前驱（写者编码完成后调用，release 发布）。
        void Link(Node* prev, Node* node) {
            prev->next.store(node, std::memory_order_release);
        }

        // 兼容入队：预留 + 立即链接（不关心序号的使用者，如测试）。
        void Push(Node* node) {
            BatchTicket t = PushReserve(node);
            Link(t.prev, node);
        }

        // 消费者批量 drain（单线程）：取走 [first, last] 整段。
        // 返回 {first, last}；空队列返回 {nullptr, nullptr}。
        // head_ = last：last 成为新的消费者头（队列持有，调用方须保留 last
        // 不释放，下次 drain 的 first 即 last->next）。调用方释放 first..last-1。
        std::pair<Node*, Node*> DrainAll() {
            Node* head = head_;
            Node* cur = head;
            Node* first = nullptr;
            // 遍历到当前 tail，处理「断链」竞态。first 在遍历中记录（第一个
            // 非空 next）：不能在遍历后重读 head->next——遍历判空 break 与重读
            // 之间的窗口里生产者 push 的新节点会被读到，而 cur 还停在 head，
            // 返回「first=新节点、last=旧 head」的不一致对，调用方沿 first
            // 链走到 nullptr 崩溃（Linux SIGSEGV）。
            for (;;) {
                Node* next = cur->next.load(std::memory_order_acquire);
                if (next == nullptr) {
                    if (UnpackNode(tail_.Load(std::memory_order_acquire)) == cur) break;  // 已到末尾
                    // 断链：生产者已 PushReserve（tail 已换）但尚未 Link，短暂等待。
                    while (cur->next.load(std::memory_order_acquire) == nullptr) {
                        std::this_thread::yield();
                    }
                    continue;
                }
                if (first == nullptr) first = next;   // 遍历中记录第一个节点
                cur = next;
            }
            head_ = cur;
            return { first, cur };
        }

        // 是否为空（仅消费者调用）。
        // 关键: 必须把「断链」算作非空——生产者在 PushReserve 与 Link 之间
        // head_->next 暂时是 nullptr，此时队列里其实有在途节点。
        // 若把断链窗口误判为空，复查循环 break 后该节点无人 drain（写者等
        // done 永远不醒，实测卡死）。
        bool IsEmpty() const {
            if (head_->next.load(std::memory_order_acquire) != nullptr)
                return false;
            return UnpackNode(tail_.Load(std::memory_order_acquire)) == head_;
        }

        // 当前入队序号（观测用）。
        uint64_t Seq() const {
            return tail_.Load(std::memory_order_acquire).hi;
        }

        // 设置入队序号基线（WAL 构造/轮转后新 WAL 的起始序号；仅无写者时调用）。
        // 首个 PushReserve 的序号 = base + 1。
        // WR-D5: CAS 失败时 CompareExchangeWeak 已把 old 回写为当前 tail
        //   （lo 可能已被并发入队换掉）；neu 必须用回写后的 old 整体重建，
        //   只重置 neu.hi 会把过期的节点指针写回 tail，损坏队列链。
        //   契约上本函数仅在无写者时调用，重建是防御性兜底。
        void SetBaseSeq(uint64_t base) {
            port::Uint128 old = tail_.Load(std::memory_order_relaxed);
            for (;;) {
                const port::Uint128 neu = PackTail(UnpackNode(old), base);
                if (tail_.CompareExchangeWeak(old, neu, std::memory_order_acq_rel))
                    return;
                // old 已被 CAS 回写为最新值，下一轮据此重建 neu（含 lo）。
            }
        }

    private:
        port::Atomic128 tail_{ port::Uint128{} };  // 生产者侧（128 位原子，lo=node hi=seq）
        Node* head_{ nullptr };               // 消费者侧（单消费者私有，非原子）
        Node* initial_dummy_{ nullptr };      // 初始哨兵（仅析构释放，防双重释放）
    };

} // namespace lsm
