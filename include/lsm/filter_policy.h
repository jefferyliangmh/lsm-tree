// ============================================================================
// 文件: include/lsm/filter_policy.h
// 模块: 过滤器策略（bits_per_key 决策）
// 职责: 决定每张新 SST 的 Bloom 位数（bits_per_key）以及是否启用学习型前缀
//   包装；不改变磁盘上经典 Bloom 的字节布局。
//
// 设计要点:
//   - StandardBloomPolicy: 固定沿用 tuned_bits，不做自适应（默认策略）。
//   - AdaptiveBloomPolicy: 按层调整（L0 短命减 2 位，深层查询多加位），
//     并根据观测窗口的假阳性率（FPR）在 [bloom_bits_min, bloom_bits_max]
//     内逐次 ±1 位微调；learned 开关决定是否加 LRNB 前缀包装。
//   - Tune 依据 FilterTelemetry 的原子计数（relaxed 读，仅统计用途），
//     样本不足（<64 次否定判定）时不动，避免噪声抖动。
// 性能相关: 位数越高 FPR 越低（省磁盘读）但内存/构建成本越高，策略在两者间权衡。
// 注意事项: 策略只影响新构建的表；已落盘的过滤器字节不受影响。
//   策略对象构造后不可变（learned_ 只读），可并发调用；Tune 会重置遥测窗口，
//   应由单一后台决策点串行调用。
// ============================================================================
#pragma once
#include <algorithm>
#include <memory>
#include "lsm/metrics.h"
#include "lsm/options.h"

namespace lsm {

    // 过滤器策略只决定“下一张表用多少 bit”以及是否启用学习型前缀模型。
    // 磁盘上的经典 Bloom 布局保持不变；学习型模型是 Bloom 块前的可选包装。
    class FilterPolicy {
    public:
        virtual ~FilterPolicy() = default;
        // 策略名（诊断/日志用静态字符串）。
        virtual const char* Name() const noexcept = 0;
        // 功能: 决定指定层新表的 bits_per_key。
        // 参数: level 目标层号；tuned_bits 当前全局调优值；opt 配置上下界。
        // 返回: 每 key 位数（≥1）。线程安全: 实现均为 const 纯决策，可并发。
        virtual int BitsForLevel(int level, int tuned_bits, const Options& opt) const = 0;
        // 根据一个观测窗口更新 tuned bits。样本不足时原样返回。
        // 参数: current_bits 当前值；telemetry 观测窗口（调用后可能被重置）。
        // 线程安全: 会写 telemetry，应由单一后台决策点串行调用。
        virtual int Tune(int current_bits, const Options& opt, FilterTelemetry& telemetry) const = 0;
    };

    // 标准策略：所有层统一用 tuned_bits（下限 1），不做任何自适应。
    class StandardBloomPolicy final : public FilterPolicy {
    public:
        const char* Name() const noexcept override { return "standard-bloom"; }
        // 忽略层号，直接返回 max(1, tuned_bits)。纯函数，可并发。
        int BitsForLevel(int, int tuned_bits, const Options&) const override {
            return std::max(1, tuned_bits);
        }
        // 不调优：原样返回当前位数。
        int Tune(int current_bits, const Options&, FilterTelemetry&) const override {
            return current_bits;
        }
    };

    // 自适应策略：按层分配位数 + 按假阳性率反馈微调；learned=true 时另加
    // LRNB 前缀包装（磁盘经典位图布局不变）。
    class AdaptiveBloomPolicy final : public FilterPolicy {
    public:
        // 参数: learned 是否启用学习型前缀包装（对应 FilterKind::kLearnedBloom）。
        explicit AdaptiveBloomPolicy(bool learned) : learned_(learned) {}

        const char* Name() const noexcept override {
            return learned_ ? "learned-bloom" : "adaptive-bloom";
        }

        // 功能: 按层给出 bits_per_key：L0 减 2（文件短命，省内存），
        //   深层加 min(level,3)（存活久、查询多，值得多花位），
        //   再钳制到 [bloom_bits_min, bloom_bits_max] 且 ≥1。纯决策，可并发。
        int BitsForLevel(int level, int tuned_bits, const Options& opt) const override {
            int bits = tuned_bits;
            if (level <= 0) bits -= 2;          // L0 短命，少给一点内存
            else bits += std::min(level, 3);    // 深层查询更多，加位
            bits = std::max(opt.bloom_bits_min, bits);
            bits = std::min(opt.bloom_bits_max, bits);
            return std::max(1, bits);
        }

        // 功能: 用观测窗口的假阳性率反馈调整全局位数（每次至多 ±1）。
        // 原理: fpr = 假阳性 / (假阳性 + Bloom 拒绝)；
        //   fpr > 目标*1.5 ⇒ +1 位（压假阳性）；样本 ≥256 且 fpr*4 < 目标 ⇒ -1 位
        //   （过滤能力过剩，回收内存）；样本 <64 不动（防噪声）。
        //   计数用 relaxed 读即可——只做统计决策，不承担同步语义。
        // 注意: 结束时 ResetWindow 清零窗口计数；应由单一决策点串行调用。
        int Tune(int current_bits, const Options& opt, FilterTelemetry& telemetry) const override {
            const uint64_t fp = telemetry.false_positives.load(std::memory_order_relaxed);
            const uint64_t rej = telemetry.bloom_rejects.load(std::memory_order_relaxed);
            const uint64_t neg = fp + rej;
            if (neg < 64) return current_bits;   // 样本不足分支：保持现状
            const double fpr = static_cast<double>(fp) / static_cast<double>(neg);
            int bits = current_bits;
            if (fpr > opt.bloom_target_fpr * 1.5)
                bits = std::min(opt.bloom_bits_max, current_bits + 1);
            else if (neg >= 256 && fpr * 4.0 < opt.bloom_target_fpr)
                bits = std::max(opt.bloom_bits_min, current_bits - 1);
            telemetry.ResetWindow();
            return bits;
        }

    private:
        bool learned_ = false;   // 是否启用 LRNB 前缀包装；构造后只读，可并发
    };

    // 功能: 按配置枚举创建策略实例（kAdaptiveBloom/kLearnedBloom → 自适应，
    //   其余含未知值 → 标准）。返回: 新分配的策略对象。线程安全: 纯工厂，可并发。
    inline std::unique_ptr<FilterPolicy> MakeFilterPolicy(FilterKind kind) {
        switch (kind) {
        case FilterKind::kAdaptiveBloom:
            return std::make_unique<AdaptiveBloomPolicy>(false);
        case FilterKind::kLearnedBloom:
            return std::make_unique<AdaptiveBloomPolicy>(true);
        case FilterKind::kStandardBloom:
        default:
            return std::make_unique<StandardBloomPolicy>();
        }
    }

} // namespace lsm
