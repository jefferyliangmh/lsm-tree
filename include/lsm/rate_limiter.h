#pragma once
// ============================================================================
// 文件: include/lsm/rate_limiter.h
// 模块: 后台 I/O 写限速器（计划 C.2，对标 RocksDB RateLimiter）
// 职责: 令牌桶限制后台 flush/compaction 的 SST 写字节速率，防止后台归并
//   打满磁盘带宽、挤压前台读写尾延迟。只挂后台写路径（TableBuilder），
//   绝不进 WAL 前台路径。
//
// 设计要点:
//   - 令牌桶: 速率 bytes_per_sec（0=不限速，Request 直接放行）；桶容量 =
//     100ms 配额（允许短时突发，避免逐 4KiB 块睡眠的锯齿）。
//   - 补充按流逝时间线性计算（steady_clock），无后台补 token 线程。
//   - Request(n) 在令牌不足时睡眠等待；公平性靠 mutex 串行化（后台线程
//     数少，锁争用可忽略）。
//   - SetRate 运行期可调（0=关闭限速并唤醒语义上的等待者——当前实现为
//     短睡眠片轮询，最长 10ms 内感知新速率）。
// 线程安全: 全部公开方法可并发（内部 mu_）。
// ============================================================================
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <thread>

namespace lsm {

    class RateLimiter {
    public:
        // 参数: bytes_per_sec 每秒允许字节数；0 = 不限速。
        explicit RateLimiter(uint64_t bytes_per_sec = 0) { SetRate(bytes_per_sec); }

        // 功能: 运行期调整速率（0=关闭）。立即生效于后续 Request；正在睡眠
        //   的请求最长 10ms 内感知（睡眠片轮询）。
        void SetRate(uint64_t bytes_per_sec) {
            std::lock_guard<std::mutex> lk(mu_);
            rate_ = bytes_per_sec;
            // 桶容量 = 100ms 配额（下限 4KiB：极小速率也允许单块通过）。
            burst_ = std::max<uint64_t>(4096, bytes_per_sec / 10);
            tokens_ = std::min(tokens_, static_cast<double>(burst_));
        }

        uint64_t Rate() const {
            std::lock_guard<std::mutex> lk(mu_);
            return rate_;
        }

        // 功能: 申请 n 字节的写配额；不足则等待补充。n=0 或不限速直接返回。
        // 原理: 先按流逝时间补 token（封顶 burst），够则扣减返回；不够则
        //   计算缺口所需时间，放锁睡一个短片的时长后重试（片 ≤10ms，保证
        //   SetRate 调整及时可见）。大请求（n>burst）分片扣减，避免永久饿死。
        void Request(uint64_t n) {
            if (n == 0) return;
            while (n > 0) {
                std::unique_lock<std::mutex> lk(mu_);
                if (rate_ == 0) return;   // 不限速：直接放行
                RefillLocked();
                const uint64_t take = std::min<uint64_t>(n, static_cast<uint64_t>(tokens_));
                if (take > 0) {
                    tokens_ -= static_cast<double>(take);
                    n -= take;
                    if (n == 0) return;
                }
                // 令牌不足：估算等待时长（缺口/速率），夹到 [50µs, 10ms] 睡眠片。
                const double need_sec = static_cast<double>(n) / static_cast<double>(rate_);
                auto sleep_us = static_cast<int64_t>(need_sec * 1e6);
                sleep_us = std::max<int64_t>(50, std::min<int64_t>(10000, sleep_us));
                lk.unlock();
                std::this_thread::sleep_for(std::chrono::microseconds(sleep_us));
            }
        }

    private:
        // 按流逝时间线性补 token（封顶 burst_）。调用方持 mu_。
        void RefillLocked() {
            const auto now = std::chrono::steady_clock::now();
            const double elapsed = std::chrono::duration<double>(now - last_).count();
            last_ = now;
            tokens_ = std::min(static_cast<double>(burst_),
                tokens_ + elapsed * static_cast<double>(rate_));
        }

        mutable std::mutex mu_;
        uint64_t rate_ = 0;          // 字节/秒；0=不限速
        uint64_t burst_ = 4096;      // 桶容量（字节）
        double tokens_ = 0;          // 当前令牌（字节，double 便于线性补充）
        std::chrono::steady_clock::time_point last_ = std::chrono::steady_clock::now();
    };

} // namespace lsm