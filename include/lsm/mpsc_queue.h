// ============================================================================
// 文件: include/lsm/mpsc_queue.h
// 模块: 多生产者单消费者无锁队列（MPSC）
// 职责: 提供 WAL 组提交改造用的无锁批量队列——多生产者 CAS 入队，单消费者
//   批量 drain（一次取走整批），消除「每个写者抢一把全局锁 + 每批 1 条」
//   的组提交交接开销。
//
// 设计要点（无锁队列的注意点，均已处理）:
//   - 伪共享: Node 用 alignas(64) 按缓存行对齐，生产者各自写自己的节点，
//     不互相踩同一 cache line；head_/tail_ 分属消费者/生产者侧。
//   - 内存序: 生产者 next 用 release 发布，消费者用 acquire 读；tail 用
//     acq_rel 交换，保证「交换 tail → 链接前驱 next」的顺序可见。
//   - 断链竞态: 生产者在「exchange tail」与「store 前驱 next」之间有一瞬
//     间隙，消费者遍历到 nullptr 时须区分「真空」与「断链」，断链时 yield
//     等待前驱 next 被 store（与 Vyukov MPSC 同款处理）。
//   - 批量 drain: 消费者一次取走 [first, last] 整段，调用方只处理到 last
//     （不含 last->next），避免把「下一批」节点误吞。
// 线程安全: Push 多线程安全；DrainAll 仅单消费者调用。
// ============================================================================
#pragma once
#include <atomic>
#include <thread>
#include <utility>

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

        MpscQueue() : head_(new Node()) {
            initial_dummy_ = head_;
            tail_.store(head_, std::memory_order_relaxed);
        }

        // 只释放初始哨兵：DrainAll 后 head_ 会指向业务节点（由调用方的
        // 引用计数协议释放），此时 delete head_ 即双重释放（glibc 报
        // "corrupted double-linked list"，MSVC 堆不检测故 Windows 未暴露）。
        ~MpscQueue() { delete initial_dummy_; }

        // 生产者入队（多线程安全）。
        void Push(Node* node) {
            node->next.store(nullptr, std::memory_order_relaxed);
            Node* prev = tail_.exchange(node, std::memory_order_acq_rel);
            prev->next.store(node, std::memory_order_release);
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
            // 链走到 nullptr 崩溃（Linux SIGSEGV，核心 358 行 fetch_add null）。
            for (;;) {
                Node* next = cur->next.load(std::memory_order_acquire);
                if (next == nullptr) {
                    if (tail_.load(std::memory_order_acquire) == cur) break;  // 已到末尾
                    // 断链：生产者已 exchange tail 但尚未 store 前驱 next，短暂等待。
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
        // 关键: 必须把「断链」算作非空——生产者在 exchange tail 与 store 前驱
        // next 之间 head_->next 暂时是 nullptr，此时队列里其实有在途节点。
        // 若把断链窗口误判为空，复查循环 break 后该节点无人 drain（写者等
        // done 永远不醒，ab 基准 matched 配置 8 线程实测卡死）。
        bool IsEmpty() const {
            if (head_->next.load(std::memory_order_acquire) != nullptr)
                return false;
            return tail_.load(std::memory_order_acquire) == head_;
        }

    private:
        std::atomic<Node*> tail_{ nullptr };  // 生产者侧（原子）
        Node* head_{ nullptr };               // 消费者侧（单消费者私有，非原子）
        Node* initial_dummy_{ nullptr };      // 初始哨兵（仅析构释放，防双重释放）
    };

} // namespace lsm
