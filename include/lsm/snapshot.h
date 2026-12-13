// ============================================================================
// 文件: include/lsm/snapshot.h
// 模块: 读快照（B.3）
// 职责: 定义快照句柄 Snapshot 与快照注册表 SnapshotRegistry，为 DB 提供
//   「固定序列号的一致性读」能力，并让 compaction 知道哪些旧版本仍被快照
//   引用、不可丢弃。
//
// 设计要点:
//   - 快照 = 创建瞬间的已提交序列号 seq；读快照即「只看 seq <= 快照值 的
//     最新记录」，与 memtable MVCC 点查（Get(key, snapshot_seq)）同一语义。
//   - 注册表用 multiset 允许同一 seq 挂多个快照；Sorted() 升序导出给
//     compaction 做版本保留判定；Count() 供 Stats 暴露活跃快照数（泄漏观测）。
//   - 防泄漏: Snapshot 析构自动从注册表注销（RAII）；注册表由 shared_ptr
//     共享，快照句柄晚于 DB 析构也不会访问悬空对象。
//   - 快照仅进程内有效：不写 WAL/MANIFEST，重开库后全部失效（磁盘格式零变化）。
// 性能相关: 无活跃快照时 compaction 拿到空列表，保留判定零开销退化为原逻辑。
// 注意事项: DB::GetSnapshot 返回 shared_ptr<const Snapshot>，析构自动注销、
//   防泄漏；切勿 delete 句柄指针（Snapshot 对象由 shared_ptr 管理，delete 会
//   导致双重释放）。读快照需要活着的 DB，应在 DB 析构前释放全部快照。
// ============================================================================
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <set>
#include <vector>

namespace lsm {

    // 快照注册表：记录全部活跃快照的序列号。mutex 保护，可并发注册/注销。
    // 由 DB 以 shared_ptr 持有并共享给每个 Snapshot 句柄。
    class SnapshotRegistry {
    public:
        // 功能: 登记一个快照序列号（允许重复值）。线程安全: 持锁。
        void Add(uint64_t seq) {
            std::lock_guard<std::mutex> lk(mu_);
            seqs_.insert(seq);
            count_.fetch_add(1, std::memory_order_relaxed);
        }
        // 功能: 注销一个快照序列号（只删一个实例，重复值逐个注销）。
        // 线程安全: 持锁；值不存在时静默（防御重复释放）。
        void Remove(uint64_t seq) {
            std::lock_guard<std::mutex> lk(mu_);
            auto it = seqs_.find(seq);
            if (it != seqs_.end()) {
                seqs_.erase(it);
                count_.fetch_sub(1, std::memory_order_relaxed);
            }
        }
        // 功能: 当前活跃快照数。线程安全: 持锁。
        size_t Count() const noexcept {
            // Writers only need a conservative "any snapshot is active?" test.
            // Avoid taking the registry mutex on every WriteInternal batch;
            // Sorted() keeps using mu_ for the exact compaction snapshot list.
            return count_.load(std::memory_order_relaxed);
        }
        // 功能: 升序导出全部活跃快照序列号（compaction 保留判定用）。
        // 原理: multiset 本身有序，直接拷贝；调用方拿到的是瞬时快照，
        //   导出后新建的快照 seq 更大、其可见版本必为「当前最新版」，
        //   compaction 恒保留最新版，故无需与归并过程加锁耦合。
        // 线程安全: 持锁拷贝。
        std::vector<uint64_t> Sorted() const {
            std::lock_guard<std::mutex> lk(mu_);
            return std::vector<uint64_t>(seqs_.begin(), seqs_.end());
        }

    private:
        mutable std::mutex mu_;       // 保护 seqs_
        std::multiset<uint64_t> seqs_;  // 活跃快照序列号（有序，允许重复）
        std::atomic<size_t> count_{ 0 }; // Count() 热路径快照计数镜像
    };

    // 读快照句柄：创建时固定序列号，析构自动注销（防泄漏）。
    // 不可拷贝/不可移动：句柄身份唯一，避免重复注销。
    // 用法: auto s = db.GetSnapshot(); ... db.Get(k, &v, s.get());
    //       s 析构自动注销（RAII）；切勿 delete s.get()。
    class Snapshot {
    public:
        // 功能: 构造并登记到注册表。参数: registry 共享注册表；seq 快照序列号。
        Snapshot(std::shared_ptr<SnapshotRegistry> registry, uint64_t seq)
            : registry_(std::move(registry)), sequence_(seq) {
            registry_->Add(sequence_);
        }
        // 功能: 析构自动从注册表注销（RAII 防泄漏）；不触碰 DB 本体，
        //   DB 先析构也安全（注册表由 shared_ptr 保活）。
        ~Snapshot() { registry_->Remove(sequence_); }
        Snapshot(const Snapshot&) = delete;
        Snapshot& operator=(const Snapshot&) = delete;
        Snapshot(Snapshot&&) = delete;
        Snapshot& operator=(Snapshot&&) = delete;

        // 功能: 快照固定的序列号（创建后不变）。线程安全: 只读，可并发。
        uint64_t Sequence() const noexcept { return sequence_; }

    private:
        std::shared_ptr<SnapshotRegistry> registry_;  // 共享注册表（保活）
        uint64_t sequence_;                           // 快照序列号（不变）
    };

} // namespace lsm