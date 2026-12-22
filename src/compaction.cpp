// ============================================================================
// 文件: src/compaction.cpp
// 模块: Compaction 策略选文件与归并执行
// 职责: 三种策略（Leveled/Tiered/Hybrid）挑选待归并的输入文件集，
//   SyncCompactionIO 执行 k 路归并并按 max_file_size 切分输出 SST，
//   PipelinedCompactionIO 在其前叠加数据块预取（读写流水线）。
//
// 设计要点:
//   - L0 文件由 flush 直接产出、key 区间互相重叠，必须取全部 L0 文件
//     一起归并（BuildL0Compaction）；Ln 按容量超标选最老文件为种子
//     （BuildLevelCompaction），ExpandToCleanCut 扩到「干净切割」边界。
//   - 4.1 min-heap k 路归并：opt.compaction_heap_merge 开关（默认开；
//     原线性扫描路径逐字保留，置 false 可回退作 A/B 对照）。堆路径每步
//     选最小 key 为 O(log k)，线性路径 O(k)——soak 实证 k 达数千时线性
//     路径致 compaction 停摆，故默认开；平局规则取下标更小者，保证两条
//     路径弹出顺序逐条一致（输出 SST 逐字节相同）。
//   - 4.2 user key 变化判定直接比 Slice（CompareUserKeys），仅在变化时
//     assign 复用缓冲，消除每记录一次 ToString 堆分配。
//   - 4.3 ExpandToCleanCut 用 unordered_set O(1) 判重 + max_rounds
//     轮数上界（层文件数+1）防死循环。
//   - 归并丢弃规则（B.3 快照感知）：同一 user key 恒保留最新一条；
//     旧版本仅当它是某个活跃快照（Input.active_snapshots，升序）可见的
//     最新版时才保留（游标自最大快照向小推进；无快照时零开销退化为原规则）。
//     删除标记（kDeletion）在非最底层保留（下层可能还有旧值）；串行归并
//     的最底层默认丢弃墓碑，但快照需要它，或它必须阻断更早的 Merge Operand
//     时保留。Subcompaction 将 operand 元数据集中到首段，因此还会按每 key
//     最小 operand sequence 精确保留需要的 Delete 屏障；无旧 operand 依赖的
//     bottommost tombstone 仍可回收。
//   - pipelined_compaction_io=true：归并前按 32 块窗口预取输入 SST，私有缓冲
//     受单轮 16MiB 总预算约束；当前实现是有界 read-ahead，尚非与归并并发的流水线。
// 性能相关: compaction 是写放大主因；输入选取决定归并量，归并循环是
//   CPU 热点（堆/线性开关与 Slice 比较均为此）。
// 注意事项: 本文件只产出 SST 与元数据（outputs），VersionEdit 提交由
//   调用方（db.cpp）串行执行——MANIFEST 顺序性不在本层保证。
// ============================================================================
#include "lsm/compaction.h"
#include "lsm/async_io.h"
#include "lsm/internal_key.h"
#include "lsm/merge_operator.h"
#include "lsm/sstable.h"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <exception>
#include <mutex>
#include <queue>
#include <map>
#include <set>
#include <thread>
#include <unordered_set>
#include <vector>

namespace lsm {

    // ============================================================================
    // LeveledPolicy 辅助
    // ============================================================================

    // 功能: 计算 leveled 策略下某层的目标容量（字节）：
    //       base * multiplier^(level-1)（L1 即 base，逐层几何放大）。
    // 原理: 几何级数让每层容量按倍数递增，层数 O(log(总量/base))，
    //   控制读放大；double 中间量避免整数连乘溢出。
    // 参数: level 层号（≥1）；opt 提供 base 与 multiplier。返回: 字节数。
    // 线程安全: 纯函数。
    size_t LeveledPolicy::TargetLevelSize(int level, const Options& opt) {
        double result = static_cast<double>(opt.max_bytes_for_level_base);
        // 循环: 从 L1 起逐层乘放大系数，共 level-1 次。
        for (int i = 1; i < level; ++i)
            result *= opt.max_bytes_for_level_multiplier;
        return static_cast<size_t>(result);
    }

    // 功能: 汇总一层文件的总字节数（与目标容量比较判断是否超标）。
    // 线程安全: 只读入参，纯函数。
    size_t LeveledPolicy::TotalSize(const std::vector<Version::FileMeta>& files) {
        size_t sum = 0;
        // 循环: 累加每个文件的 file_size（字节）。
        for (auto& f : files) sum += f.file_size;
        return sum;
    }

    // 功能: 把输入区间 [smallest, largest] 扩展到「干净切割」：反复吸纳
    //       指定层中与当前区间重叠的文件，直到区间不再增长。
    // 原理: 干净切割保证归并后该层不会残留与输出区间重叠的旧文件——
    //   否则同一 user key 的新旧版本分居层内两处，破坏「不相交层二分
    //   只查一个文件」的前提，导致读到旧值。区间扩张可能连锁触发新
    //   重叠，故需迭代到不动点。
    // 参数: v 当前版本；level 目标层；smallest/largest 就地扩张的区间
    //   （内部键）；files 就地追加吸纳的文件号。
    // 线程安全: 只读 v；由 compaction 调度线程在持版本快照时调用。
    void LeveledPolicy::ExpandToCleanCut(const Version& v, int level,
        std::string* smallest, std::string* largest,
        std::vector<uint64_t>* files) {
        if (level >= static_cast<int>(v.levels.size())) return;
        // 4.3：用 unordered_set 做 O(1) 成员判重，取代每文件一次 std::find 线性扫描。
        // 选择结果与原判重完全一致（同一 number 集合），仅加速。
        std::unordered_set<uint64_t> member(files->begin(), files->end());
        // 每轮至少新增一个文件才会继续，故轮数上界 = 该层文件数 + 1，杜绝异常下死循环。
        const size_t max_rounds = v.levels[level].size() + 1;
        bool changed = true;  // 本轮是否吸纳了新文件（不动点判据）
        size_t rounds = 0;    // 已执行轮数（受 max_rounds 硬上界保护）
        // 循环: 迭代扩张直到某轮无新增（changed=false，到达不动点），
        // 或达 max_rounds 上界（防御性兜底，正常必先到不动点）。
        while (changed && rounds < max_rounds) {
            ++rounds;
            changed = false;
            // 循环: 扫该层全部文件，把与当前区间重叠且未入选者吸纳进来。
            for (auto& f : v.levels[level]) {
                // 分支: 已在输入集合 → 跳过（O(1) 判重）。
                if (member.count(f.number) != 0)
                    continue;
                Slice file_smallest = UserKeyOf(Slice(f.smallest_ikey));
                Slice file_largest = UserKeyOf(Slice(f.largest_ikey));
                Slice range_smallest = UserKeyOf(Slice(*smallest));
                Slice range_largest = UserKeyOf(Slice(*largest));
                // 区间相交判定（user key 直接比 Slice，无 ToString 拷贝）。
                bool overlaps =
                    CompareUserKeys(file_smallest, range_largest) <= 0 &&
                    CompareUserKeys(file_largest, range_smallest) >= 0;
                // 分支: 不相交 → 无需吸纳。
                if (!overlaps) continue;
                // 关键: 区间边界用 internal key 比较扩张（保留完整 tag），
                // 重叠判定用 user key——两套语义不可混用。
                if (CompareInternal(Slice(f.smallest_ikey), Slice(*smallest)) < 0)
                    *smallest = f.smallest_ikey;
                if (CompareInternal(Slice(f.largest_ikey), Slice(*largest)) > 0)
                    *largest = f.largest_ikey;
                files->push_back(f.number);
                member.insert(f.number);
                changed = true;
            }
        }
    }

    // ============================================================================
    // PickCompaction（归并任务挑选）
    // ============================================================================

    // 功能: 判断 (level, +∞) 各更深层是否存在与 [smallest, largest] 区间
    //       重叠的文件——决定归并输出是否「最底层」（墓碑能否丢弃）。
    // 原理: 只要任何更深层还有同 user key 的旧数据，本次输出就不能丢
    //   删除标记，否则旧值会「复活」；发现一处重叠即短路返回 true。
    // 参数: level 输出目标层；smallest/largest 内部键区间。
    // 返回: true 存在下层重叠（非最底层）。线程安全: 只读 version。
    static bool HasOverlappingFilesBelow(const Version& version, int level,
        const std::string& smallest, const std::string& largest) {
        // 循环: 双层遍历 level 之下的每层每文件；发现重叠立即返回，
        // 全部扫完无重叠则返回 false。
        for (size_t lower = static_cast<size_t>(level + 1);
            lower < version.levels.size(); ++lower) {
            for (const auto& file : version.levels[lower]) {
                Slice file_smallest = UserKeyOf(Slice(file.smallest_ikey));
                Slice file_largest = UserKeyOf(Slice(file.largest_ikey));
                if (CompareUserKeys(file_largest, UserKeyOf(Slice(smallest))) >= 0 &&
                    CompareUserKeys(file_smallest, UserKeyOf(Slice(largest))) <= 0)
                    return true;
            }
        }
        return false;
    }

    // 功能: tiered（size-tiered）策略输入构建：整层全部文件一起归并，
    //       输出到下一层（已是最后一层则原地归并）。
    // 原理: tiered 允许层内 key 区间重叠、按文件数触发整层合并，写放大
    //   低于 leveled（不做 clean-cut 扩张），代价是读放大更高。
    // C0.2 守卫: 最底层原地归并（to_level==from_level）仅当按字节估算的
    //   输出文件数严格小于输入文件数才执行——否则每轮重写同样多的文件，
    //   文件数永不下降，后台会无限重写并让前台永久处于 backlog 减速。
    //   估算用 Σfile_size / max_file_size 上取整（不假设去重收益，保守）。
    // 参数: v 版本快照；level 触发层；opt 输出切分配置。
    // 返回: 输入描述（空层/守卫拦截返回空输入）。
    // 线程安全: 只读 v；compaction 调度线程调用。
    CompactionPolicy::Input BuildTiered(const Version& v, int level, const Options& opt) {
        CompactionPolicy::Input in;
        in.from_level = level;
        const int last = static_cast<int>(v.levels.size()) - 1;
        // 分支: 层号非法或空层 → 返回空输入（调用方据 input_file_numbers 判空）。
        if (last < 0 || level < 0 || level >= static_cast<int>(v.levels.size()) ||
            v.levels[level].empty())
            return in;
        in.to_level = (level < last) ? level + 1 : level;
        // C0.2: 最底层原地归并守卫——估算输出文件数不降则拒绝（空输入）。
        if (in.to_level == in.from_level) {
            const size_t chunk = opt.max_file_size > 0 ? opt.max_file_size : 1;
            size_t total = 0;
            for (const auto& f : v.levels[level]) total += f.file_size;
            const size_t est_files = (total + chunk - 1) / chunk;
            if (est_files >= v.levels[level].size()) return in;
        }

        bool first = true;  // 首文件用于初始化区间边界
        // 循环: 收入整层全部文件号，同时用 internal key 比较扩出总区间。
        for (const auto& f : v.levels[level]) {
            in.input_file_numbers.push_back(f.number);
            if (first) {
                in.smallest_ikey = f.smallest_ikey;
                in.largest_ikey = f.largest_ikey;
                first = false;
                continue;
            }
            if (CompareInternal(Slice(f.smallest_ikey), Slice(in.smallest_ikey)) < 0)
                in.smallest_ikey = f.smallest_ikey;
            if (CompareInternal(Slice(f.largest_ikey), Slice(in.largest_ikey)) > 0)
                in.largest_ikey = f.largest_ikey;
        }

        // is_bottommost 判定：目标层自身（跨层时）或任何更深层存在区间
        // 重叠 → 非最底层，归并必须保留删除标记。
        bool foreign = false;
        if (in.to_level != in.from_level &&
            !v.Overlapping(in.to_level, in.smallest_ikey, in.largest_ikey).empty())
            foreign = true;
        if (HasOverlappingFilesBelow(v, in.to_level, in.smallest_ikey, in.largest_ikey))
            foreign = true;
        in.is_bottommost = !foreign;
        return in;
    }

    // 功能: tiered 策略的层触发文件数：L0 取 min(fanout, level0_trigger)
    //       （下限 2），其余层为 fanout（下限 2）。
    // 原理: L0 与 leveled 共用 level0_trigger 口径，避免两套阈值打架；
    //   fanout≥2 保证至少两文件才归并（单文件归并无意义）。
    // 线程安全: 纯函数。
    size_t TieredTrigger(int level, const Options& opt) {
        const int fanout = std::max(2, opt.tiered_fanout);
        // 分支: L0 用两套阈值夹逼；Ln 直接用 fanout。
        if (level == 0)
            return static_cast<size_t>(std::max(2, std::min(fanout, std::max(1, opt.level0_trigger))));
        return static_cast<size_t>(fanout);
    }

    // 功能: L0 归并输入选取（触发条件：L0 文件数 ≥ level0_trigger）：
    //       全部 L0 文件 + L1 中与总区间重叠的文件，再对 L1 做干净切割扩张。
    // 原理: 关键: L0 文件由 flush 直接产出，key 区间互相重叠——同一
    //   user key 的新旧版本可能分散在任意 L0 文件里，漏掉任何一个都可能
    //   把旧版本留在 L0、新版本被推到 L1，读序颠倒。因此必须全量取 L0，
    //   不能像 Ln 那样只选一个种子。L1 侧重叠文件必须一起归并，否则
    //   输出与残留 L1 文件区间相交，破坏 L1 二分查找前提。
    // 参数: v 版本快照（调用方保证 L0 非空）。返回: 输入描述。
    // 线程安全: 只读 v；compaction 调度线程调用。
    LeveledPolicy::Input LeveledPolicy::BuildL0Compaction(const Version& v) {
        Input in;
        in.from_level = 0;
        in.to_level = 1;

        auto& l0 = v.levels[0];
        in.smallest_ikey = l0[0].smallest_ikey;
        in.largest_ikey = l0[0].largest_ikey;
        // 循环: 收入全部 L0 文件并扩出覆盖总区间（internal key 比较）。
        for (auto& f : l0) {
            in.input_file_numbers.push_back(f.number);
            if (CompareInternal(Slice(f.smallest_ikey), Slice(in.smallest_ikey)) < 0)
                in.smallest_ikey = f.smallest_ikey;
            if (CompareInternal(Slice(f.largest_ikey), Slice(in.largest_ikey)) > 0)
                in.largest_ikey = f.largest_ikey;
        }

        // L1 重叠文件全部纳入输入（4.4：Overlapping 返回指针，零元数据拷贝）。
        auto l1_overlap = v.Overlapping(1, in.smallest_ikey, in.largest_ikey);
        for (const auto* f : l1_overlap) in.input_file_numbers.push_back(f->number);
        // 分支: 有重叠才需干净切割扩张（扩张可能连锁吸纳更多 L1 文件）。
        if (!l1_overlap.empty())
            ExpandToCleanCut(v, 1, &in.smallest_ikey, &in.largest_ikey,
                &in.input_file_numbers);

        in.is_bottommost = !HasOverlappingFilesBelow(v, in.to_level,
            in.smallest_ikey, in.largest_ikey);
        return in;
    }

    // C3「最老 N 个」L0→L1 选取。正确性论证：
    //   部分下推的风险是「留下文件里的旧值盖住已下推的新值」——只有当留下
    //   文件与选中段存在公共 user key 且留下文件含更旧版本时才会发生。
    //   文件内最小 seq 无法从元数据得到，无法仅凭末序号排除该风险，故采用
    //   双重保守守卫，全部满足才部分下推，否则回退全量：
    //   ① 所有 L0 文件末序号已知（tag6），按末序号升序取最老 N 个，留下
    //      文件末序号严格大于选中段最大值（数据年龄整体更新）；
    //   ② 选中段与每个留下文件的 user key 区间不相交（无公共 key，覆盖序
    //      无从破坏）。随机键负载下区间几乎总相交 → 自动回退全量；顺序/
    //      分段键负载下守卫生效，单轮归并体量降为 N 个文件。
    //   输出文件号最新，L0 读序新→旧不被破坏；L1 侧重叠纳入 + 干净切割
    //   与全量路径同规则，层内不相交不变量不受影响。
    LeveledPolicy::Input LeveledPolicy::BuildL0OldestNCompaction(const Version& v, int n) {
        Input in;
        if (v.levels.empty() || n < 1) return in;
        const auto& l0 = v.levels[0];
        if (l0.size() <= static_cast<size_t>(n)) return in;  // 不够分 → 全量路径
        // 末序号必须全部已知（旧格式文件缺 tag6 → 回退全量，保守）。
        for (const auto& f : l0)
            if (f.last_sequence == 0) return in;
        // 按末序号升序排（数据年龄：小=老）。平局按文件号升序，保证确定性。
        std::vector<const Version::FileMeta*> aged;
        aged.reserve(l0.size());
        for (const auto& f : l0) aged.push_back(&f);
        std::sort(aged.begin(), aged.end(),
            [](const Version::FileMeta* a, const Version::FileMeta* b) {
                if (a->last_sequence != b->last_sequence)
                    return a->last_sequence < b->last_sequence;
                return a->number < b->number;
            });
        const uint64_t boundary = aged[static_cast<size_t>(n) - 1]->last_sequence;
        // 守卫①：留下文件的数据必须整体新于选中段——留下文件的最小记录 seq
        // 不可得，用「留下文件末序号 > boundary 且 user key 区间与选中段不相交」
        // 双条件兜底：区间不相交时不存在公共 key，覆盖序无从破坏。
        std::string sel_min, sel_max;
        for (int i = 0; i < n; ++i) {
            const auto* f = aged[static_cast<size_t>(i)];
            if (sel_min.empty() ||
                CompareInternal(Slice(f->smallest_ikey), Slice(sel_min)) < 0)
                sel_min = f->smallest_ikey;
            if (sel_max.empty() ||
                CompareInternal(Slice(f->largest_ikey), Slice(sel_max)) > 0)
                sel_max = f->largest_ikey;
        }
        for (size_t i = static_cast<size_t>(n); i < aged.size(); ++i) {
            const auto* f = aged[i];
            if (f->last_sequence <= boundary) return in;  // 年龄序不满足
            // 区间相交判定（user key 口径，端点相接也算相交）。
            const Slice f_uk_min = UserKeyOf(Slice(f->smallest_ikey));
            const Slice f_uk_max = UserKeyOf(Slice(f->largest_ikey));
            const Slice s_uk_min = UserKeyOf(Slice(sel_min));
            const Slice s_uk_max = UserKeyOf(Slice(sel_max));
            if (CompareUserKeys(f_uk_min, s_uk_max) <= 0 &&
                CompareUserKeys(f_uk_max, s_uk_min) >= 0)
                return in;  // 相交 → 回退全量（保守，绝不破坏覆盖序）
        }
        // 成立：构建选中段 → L1 的任务（L1 重叠 + 干净切割与全量路径同规则）。
        in.from_level = 0;
        in.to_level = 1;
        in.smallest_ikey = sel_min;
        in.largest_ikey = sel_max;
        for (int i = 0; i < n; ++i)
            in.input_file_numbers.push_back(aged[static_cast<size_t>(i)]->number);
        auto l1_overlap = v.Overlapping(1, in.smallest_ikey, in.largest_ikey);
        for (const auto* f : l1_overlap) in.input_file_numbers.push_back(f->number);
        if (!l1_overlap.empty())
            ExpandToCleanCut(v, 1, &in.smallest_ikey, &in.largest_ikey,
                &in.input_file_numbers);
        in.is_bottommost = !HasOverlappingFilesBelow(v, in.to_level,
            in.smallest_ikey, in.largest_ikey);
        return in;
    }

    // L0 按文件号降序存放（下标 0 是最新）。只取最新的 batch 个，并至少留下
    // 一个更老的文件。输出拿到更新的文件号，读序仍是新→旧。不能合并最老的
    // 几个：那样输出会变成最新文件，旧值会盖住尚未参与合并的新值。
    LeveledPolicy::Input LeveledPolicy::BuildIntraL0Compaction(const Version& v, int batch) {
        Input in;
        in.from_level = 0;
        in.to_level = 0;
        in.is_bottommost = false;
        if (v.levels.empty() || v.levels[0].size() < 3 || batch < 2) return in;
        const auto& l0 = v.levels[0];
        const int n = std::min(batch, static_cast<int>(l0.size()) - 1);
        if (n < 2) return in;
        in.smallest_ikey = l0[0].smallest_ikey;
        in.largest_ikey = l0[0].largest_ikey;
        for (int i = 0; i < n; ++i) {
            const auto& f = l0[static_cast<size_t>(i)];
            in.input_file_numbers.push_back(f.number);
            if (CompareInternal(Slice(f.smallest_ikey), Slice(in.smallest_ikey)) < 0)
                in.smallest_ikey = f.smallest_ikey;
            if (CompareInternal(Slice(f.largest_ikey), Slice(in.largest_ikey)) > 0)
                in.largest_ikey = f.largest_ikey;
        }
        return in;
    }

    // 功能: Ln（n≥1）归并输入选取（触发条件：层容量超过 TargetLevelSize）：
    //       选文件号最小（最老）的文件为种子，本层干净切割扩张后，纳入
    //       n+1 层全部重叠文件并对 n+1 层再做干净切割。
    // 原理: 最老优先（最小 number）让冷数据先下沉，近似轮转公平，避免
    //   同一区间反复重写；两层都做 clean-cut 保证输出与两层残留文件
    //   均不相交。种子只有一个文件起步，归并量可控（对比 L0 全量）。
    // 参数: v 版本快照；level 源层号。返回: 输入描述（空层返回空输入）。
    // 线程安全: 只读 v；compaction 调度线程调用。
    LeveledPolicy::Input LeveledPolicy::BuildLevelCompaction(const Version& v,
        int level) {
        Input in;
        in.from_level = level;
        in.to_level = level + 1;

        auto& src = v.levels[level];
        const Version::FileMeta* seed = nullptr;  // 种子：该层文件号最小（最老）者
        // 循环: 线性找最小文件号；层内按 key 排序，number 无序，须全扫。
        for (auto& f : src) {
            if (!seed || f.number < seed->number) seed = &f;
        }
        if (!seed) return in;

        in.smallest_ikey = seed->smallest_ikey;
        in.largest_ikey = seed->largest_ikey;
        in.input_file_numbers.push_back(seed->number);
        // 本层扩张：吸纳与种子区间重叠的同层文件（tiered 历史布局可能重叠）。
        ExpandToCleanCut(v, level, &in.smallest_ikey, &in.largest_ikey,
            &in.input_file_numbers);

        // 下一层重叠文件全部纳入，再对下一层做干净切割（区间可能继续扩张）。
        auto next_overlap = v.Overlapping(level + 1, in.smallest_ikey, in.largest_ikey);
        for (const auto* f : next_overlap) in.input_file_numbers.push_back(f->number);
        if (!next_overlap.empty())
            ExpandToCleanCut(v, level + 1, &in.smallest_ikey, &in.largest_ikey,
                &in.input_file_numbers);

        // C3 trivial move：干净切割后仍是单文件、目标层无重叠 → 只改元数据
        // 层归属，不读不写数据块。前提：源层两两不相交（扩张不会因重叠吸纳
        // 额外文件，单文件即完整干净切割）；更深层重叠由 is_bottommost 判定
        // 保留墓碑，平移不丢任何记录，读正确性与归并完全一致。
        if (in.input_file_numbers.size() == 1 && next_overlap.empty() &&
            level >= 1 && v.IsLevelDisjoint(level)) {
            in.trivial_move = true;
        }
        in.is_bottommost = !HasOverlappingFilesBelow(v, in.to_level,
            in.smallest_ikey, in.largest_ikey);
        return in;
    }

    // 按已落盘字节估算 intra-L0 会切出几个 SST。不小于输入个数就不做：
    // 输出文件数不下降时，下一轮还会选中同一批，Compact 永不返回。
    // 估算不假设去重收益。file_size 为 0 时拒绝（没有尺寸就不当作能变少）。
    bool IntraL0ReducesFiles(const Version& v, const CompactionPolicy::Input& in,
        const Options& opt) {
        if (in.input_file_numbers.empty() || v.levels.empty()) return false;
        const size_t chunk = opt.max_file_size == 0 ? size_t{1} : opt.max_file_size;
        size_t total = 0;
        for (uint64_t number : in.input_file_numbers) {
            for (const auto& f : v.levels[0]) {
                if (f.number == number) {
                    total += f.file_size;
                    break;
                }
            }
        }
        if (total == 0) return false;
        const size_t estimated = (total + chunk - 1) / chunk;
        return estimated < in.input_file_numbers.size();
    }

    // 功能: leveled 策略挑选入口：L0 文件数触发优先，其次自 L1 起找
    //       第一个容量超标层；每次至多返回一个归并任务。
    // 原理: L0 积压直接阻塞写入（背压 stop 阈值），必须最优先疏通；
    //   容量超标层从浅到深选，浅层数据更新、归并收益更高。
    // 参数: v 版本快照；opt 触发阈值与层容量配置。
    // 返回: 0 或 1 个输入描述。线程安全: 只读 v；调度线程调用。
    std::vector<CompactionPolicy::Input> LeveledPolicy::PickCompaction(
        const Version& v, const Options& opt, int max_tasks) {
        std::vector<Input> result;
        if (v.levels.empty()) return result;
        if (max_tasks < 1) max_tasks = 1;

        // 分支: L0 堆得明显高于触发线时，先把最新的一批合成一个仍留在 L0 的文件，
        // 避免一次 L0→L1 吞进几十个文件。降到触发线附近再做全量 L0→L1。
        // 全量下推不能改成「只拿最老的几个」：随机键下 L0 互相重叠，漏掉较新的
        // 文件会让旧值进入 L1、新值留在 L0，读序颠倒。
        // L0 任务吞全部 L0 + L1 重叠，与任何 Ln 任务都可能共享文件——
        // 选中 L0 任务即独占本轮（不与其他任务并行）。
        if (v.levels[0].size() >= static_cast<size_t>(opt.level0_trigger)) {
            const size_t intra_at = static_cast<size_t>(std::max(opt.level0_trigger * 2, 4));
            if (!opt.disable_intra_l0 && v.levels[0].size() >= intra_at) {
                Input intra = BuildIntraL0Compaction(v, std::max(2, opt.level0_trigger));
                if (IntraL0ReducesFiles(v, intra, opt)) {
                    result.push_back(std::move(intra));
                    return result;
                }
            }
            // C3: 最老 N 个部分下推（守卫不满足返回空 → 回退全量）。
            if (opt.l0_compaction_oldest_n > 0) {
                Input oldest = BuildL0OldestNCompaction(v, opt.l0_compaction_oldest_n);
                if (!oldest.input_file_numbers.empty()) {
                    result.push_back(std::move(oldest));
                    return result;
                }
            }
            result.push_back(BuildL0Compaction(v));
            return result;
        }

        // C.1: 已选任务占用的文件号集合——后续任务必须与之完全不相交，
        // 否则两个归并会同时删/读同一文件（提交竞态 + 数据损坏）。
        std::unordered_set<uint64_t> claimed;
        auto intersects = [&claimed](const Input& in) {
            for (uint64_t n : in.input_file_numbers)
                if (claimed.count(n)) return true;
            return false;
        };

        // 循环: 自 L1 起逐层比较实际容量与目标容量。max_tasks=1 时首个超标层
        // 即返回（既有行为）；>1 时继续扫更深层，收集文件集互不相交的多任务。
        // 相邻层任务可能共享文件（Ln 种子 + Ln+1 重叠），intersects 守卫拦截。
        for (int level = 1; level + 1 < static_cast<int>(v.levels.size()); ++level) {
            size_t size = TotalSize(v.levels[level]);
            size_t target = TargetLevelSize(level, opt);
            if (size > target && !v.levels[level].empty()) {
                Input in = BuildLevelCompaction(v, level);
                if (in.input_file_numbers.empty()) continue;
                // DownForce 决策观测：候选与拦截计数（纯观测，不改决策）。
                conflict_candidates_.fetch_add(1, std::memory_order_relaxed);
                if (intersects(in)) {
                    conflict_blocked_.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                for (uint64_t n : in.input_file_numbers) claimed.insert(n);
                result.push_back(std::move(in));
                if (static_cast<int>(result.size()) >= max_tasks) break;
            }
        }
        return result;
    }

    // 功能: tiered 策略挑选入口：自 L0 起找第一个文件数达 TieredTrigger
    //       的层，整层归并（含最后一层的原地归并）。
    // 线程安全: 只读 v；调度线程调用。
    std::vector<CompactionPolicy::Input> TieredPolicy::PickCompaction(
        const Version& v, const Options& opt, int max_tasks) {
        std::vector<Input> result;
        if (max_tasks < 1) max_tasks = 1;
        // C.1: 已选任务占用文件号——tiered 整层归并只含本层文件，跨层天然
        // 不相交；仍用集合守卫兜底（防 BuildTiered 未来纳入下层文件）。
        std::unordered_set<uint64_t> claimed;
        // 循环: 浅层优先扫描；max_tasks=1 首个达标层即返回（既有行为），
        // >1 继续收集文件集互不相交的更深层任务。
        // C0.2: 最底层可能被重写守卫拦截（返回空输入）——跳过继续扫，
        // 不得把空任务返回给调度方（空任务会白跑一轮且掩盖其他层需求）。
        for (int level = 0; level < static_cast<int>(v.levels.size()); ++level) {
            if (v.levels[level].size() >= TieredTrigger(level, opt)) {
                Input in = BuildTiered(v, level, opt);
                if (in.input_file_numbers.empty()) continue;
                bool overlap = false;
                for (uint64_t n : in.input_file_numbers)
                    if (claimed.count(n)) { overlap = true; break; }
                if (overlap) continue;
                for (uint64_t n : in.input_file_numbers) claimed.insert(n);
                result.push_back(std::move(in));
                if (static_cast<int>(result.size()) >= max_tasks) break;
            }
        }
        return result;
    }

    // 功能: hybrid 策略挑选入口：按观测读写比分派——写密集
    //       （observed_write_read_ratio ≥ hybrid_write_heavy_ratio）时
    //       年轻层（< hybrid_leveled_from）走 tiered（低写放大），
    //       其余层走 leveled（低读放大）；读密集时全层 leveled。
    // 原理: 开关分派兼顾两种负载：写多用 tiered 少重写，读多用 leveled
    //   保二分。注意磁盘既有布局仍由 RefreshLevelLayout 按事实判定，
    //   与本策略选择无关（读正确性不依赖策略一致性）。
    // 线程安全: 只读 v；调度线程调用。
    std::vector<CompactionPolicy::Input> HybridPolicy::PickCompaction(
        const Version& v, const Options& opt, int max_tasks) {
        std::vector<Input> result;
        if (v.levels.empty()) return result;
        if (max_tasks < 1) max_tasks = 1;
        const bool write_heavy =
            opt.observed_write_read_ratio >= opt.hybrid_write_heavy_ratio;
        // use_tiered: 该层是否走 tiered 路径（写密集且属年轻层）。
        auto use_tiered = [&](int level) {
            return write_heavy && level < opt.hybrid_leveled_from;
        };

        // 分支: L0 触发最优先；按 use_tiered 分派整层归并或全量 L0 归并。
        // L0 任务与任何 Ln 任务可能共享文件 → 独占本轮（不并行）。
        if (v.levels[0].size() >= static_cast<size_t>(std::max(1, opt.level0_trigger))) {
            if (use_tiered(0)) result.push_back(BuildTiered(v, 0, opt));
            else {
                LeveledPolicy leveled;
                const size_t intra_at = static_cast<size_t>(std::max(opt.level0_trigger * 2, 4));
                if (!opt.disable_intra_l0 && v.levels[0].size() >= intra_at) {
                    auto intra = leveled.BuildIntraL0Compaction(v, std::max(2, opt.level0_trigger));
                    if (IntraL0ReducesFiles(v, intra, opt)) {
                        result.push_back(std::move(intra));
                        return result;
                    }
                }
                // C3: 与 leveled 入口同一口径的最老 N 部分下推。
                if (opt.l0_compaction_oldest_n > 0) {
                    auto oldest = leveled.BuildL0OldestNCompaction(v, opt.l0_compaction_oldest_n);
                    if (!oldest.input_file_numbers.empty()) {
                        result.push_back(std::move(oldest));
                        return result;
                    }
                }
                result.push_back(leveled.BuildL0Compaction(v));
            }
            return result;
        }

        // C.1: 已选任务占用文件号集合（跨层不相交守卫）。
        std::unordered_set<uint64_t> claimed;
        auto try_add = [this, &claimed, &result, max_tasks](Input in) {
            if (in.input_file_numbers.empty()) return false;
            // DownForce 决策观测：候选与拦截计数（纯观测，不改决策）。
            conflict_candidates_.fetch_add(1, std::memory_order_relaxed);
            for (uint64_t n : in.input_file_numbers)
                if (claimed.count(n)) {
                    conflict_blocked_.fetch_add(1, std::memory_order_relaxed);
                    return false;
                }
            for (uint64_t n : in.input_file_numbers) claimed.insert(n);
            result.push_back(std::move(in));
            return static_cast<int>(result.size()) >= max_tasks;
        };

        // 循环: 中间层逐层判定——tiered 层看文件数、leveled 层看容量。
        // max_tasks=1 首个达标即返回（既有行为）；>1 收集互不相交多任务。
        for (int level = 1; level + 1 < static_cast<int>(v.levels.size()); ++level) {
            if (use_tiered(level) &&
                v.levels[level].size() >= TieredTrigger(level, opt)) {
                Input in = BuildTiered(v, level, opt);
                if (!in.input_file_numbers.empty()) {
                    if (try_add(std::move(in))) return result;
                    continue;   // 已选中该层 tiered 任务，不再做容量判定
                }
                // C0.2: 被重写守卫拦截 → 落到下方容量判定继续扫描。
            }
            const size_t size = LeveledPolicy::TotalSize(v.levels[level]);
            const size_t target = LeveledPolicy::TargetLevelSize(level, opt);
            if (size > target && !v.levels[level].empty()) {
                LeveledPolicy leveled;
                if (try_add(leveled.BuildLevelCompaction(v, level))) return result;
            }
        }

        // 分支: 最后一层无下家，仅在 tiered 模式下做原地归并（文件数触发）。
        // C0.2: 重写守卫拦截时返回空输入，不入结果。
        const int last = static_cast<int>(v.levels.size()) - 1;
        if (last > 0 && use_tiered(last) &&
            v.levels[last].size() >= TieredTrigger(last, opt) &&
            static_cast<int>(result.size()) < max_tasks) {
            Input in = BuildTiered(v, last, opt);
            if (!in.input_file_numbers.empty()) try_add(std::move(in));
        }
        return result;
    }

    // 功能: 按配置的策略枚举创建策略对象（工厂）；未知值兜底 leveled。
    // 线程安全: 无共享状态；DB 打开时调用一次。
    std::unique_ptr<CompactionPolicy> MakeCompactionPolicy(CompactionStyle style) {
        switch (style) {
        case CompactionStyle::kSizeTiered:
            return std::make_unique<TieredPolicy>();
        case CompactionStyle::kHybrid:
            return std::make_unique<HybridPolicy>();
        case CompactionStyle::kLeveled:
        default:
            return std::make_unique<LeveledPolicy>();
        }
    }

    // ============================================================================
    // SyncCompactionIO::Run：按 max_file_size 切分输出
    // ============================================================================

    // 功能: 执行一次 compaction 的 k 路归并：把全部输入 SST 的记录按
    //       internal key 序归并，同一 user key 只保留最新一条，按
    //       max_file_size 切分输出多个 SST，元数据写入 outputs。
    // 原理: 输入迭代器各自有序（SST 内 internal key 升序），每步取全局
    //   最小 key 即得归并序；同 user key 的记录因 seq 降序排列，最新一条
    //   最先弹出，后续旧版本直接丢弃。堆开关（4.1）与 Slice 比较（4.2）
    //   都是归并循环这一 CPU 热点的优化，两条路径输出逐条一致。
    // 参数: input 输入描述（含目标层与 is_bottommost）；readers 与输入
    //   文件一一对应的读取器；output_dir 输出目录；allocate_file_number
    //   全局文件号分配回调（内部走 VersionSet 预留号池）；opt 归并/切分
    //   配置；outputs 出参，输出 SST 元数据列表（失败时被清空）。
    // 返回: OK 或首个错误；任何失败都会清理已产出的全部输出文件，
    //   调用方不会提交半成品 VersionEdit。
    // 线程安全: 每个 compaction 任务独占调用；文件号分配回调内部自带锁。
    // 注意: 本函数只产出文件与元数据，MANIFEST 提交由调用方串行执行。
    Status SyncCompactionIO::Run(const CompactionPolicy::Input& input,
        const std::vector<std::shared_ptr<TableReader>>& readers,
        const std::string& output_dir,
        const std::function<Status(uint64_t*)>& allocate_file_number,
        const Options& opt,
        const MergeOperator* merge_op,
        std::vector<VersionEdit::FileMeta>* outputs) {
        outputs->clear();
        // 分支: 无输入文件 → 空归并直接成功；缺分配回调 → 参数错误。
        if (readers.empty()) return Status::OK();
        if (!allocate_file_number)
            return Status::InvalidArgument("missing file number allocator");

        ScopedDurationRecorder merge_pipeline_timer(
            phase_metrics_.merge_pipeline, phase_metrics_.enabled);

        // subcompaction：L0→L1 全量下推按 key 均匀分 N 段、N 线程并行归并
        //（归并占 compaction 99%+ 耗时，分区并行是 L0→L1 唯一加速手段——
        // L0 文件 key 重叠不能多任务并行，只能分段）。
        // 阈值：仅输入 reader >= 6（L0 明显堆积）才分区——小 compaction
        // （几十条记录）分区固定开销（线程创建/采样/Seek）大于并行收益，
        // 实测 2-3 个 reader 时 subcompaction 反而慢 2-3 倍。
        if (opt.subcompaction_threads > 1 && readers.size() >= 6) {
            return RunSubcompaction(input, readers, output_dir, allocate_file_number,
                opt, merge_op, outputs);
        }

        // Cand: 归并候选——每个输入 SST 一个顺序迭代器（下标即平局裁决序）。
        struct Cand { std::unique_ptr<TableReader::Iterator> it; };
        std::vector<Cand> cands;
        cands.reserve(readers.size());
        // 循环: 为每个输入 reader 建迭代器并定位到首条记录；任一 reader
        // 为空或迭代器初始化出错立即失败返回（尚未产出任何输出文件）。
        for (auto& r : readers) {
            if (!r) return Status::InvalidArgument("null compaction input reader");
            {
                ScopedDurationRecorder input_timer(phase_metrics_.input_read,
                    phase_metrics_.enabled);
                cands.push_back({ std::make_unique<TableReader::Iterator>(r.get()) });
            }
            if (!cands.back().it->status().ok())
                return cands.back().it->status();
        }

        // 先为第一个输出 SST 取号建 builder（即使最终为空也会在收尾时清理）。
        uint64_t out_number = 0;   // 当前输出 SST 的全局文件号
        std::string out_path;      // 当前输出 SST 的完整路径
        Status alloc_st = allocate_file_number(&out_number);
        if (!alloc_st.ok()) return alloc_st;
        out_path = output_dir + "/" + std::to_string(out_number) + ".sst";
        std::unique_ptr<TableBuilder> builder;
        {
            ScopedDurationRecorder output_open_timer(phase_metrics_.output_open,
                phase_metrics_.enabled);
            builder = std::make_unique<TableBuilder>(out_path, opt);
        }
        builder->SetRateLimiter(rate_limiter_);   // C.2 后台写限速（可空）
        // cleanup_outputs: 失败兜底——关掉当前 builder 并删除当前半成品与
        // 全部已定型的输出 SST，清空元数据；保证失败不留孤儿文件、
        // 调用方不会把半成品提交进 MANIFEST。删除失败忽略（Recover 会清孤儿）。
        auto cleanup_outputs = [&] {
            builder.reset();
            (void)FileSystem::Default()->DeleteFile(out_path);
            // 循环: 逐个删除已登记进 outputs 的输出文件。
            for (const auto& output : *outputs) {
                (void)FileSystem::Default()->DeleteFile(output_dir + "/" +
                    std::to_string(output.file_number) + ".sst");
            }
            outputs->clear();
        };
        std::string out_smallest, out_largest;  // 当前输出文件的 ikey 区间边界
        bool out_has_entry = false;             // 当前输出是否已写入过记录
        uint64_t out_max_seq = 0;               // C3：当前输出已写入记录的最大 seq

        std::string last_user_key;   // 上一条已处理记录的 user key（去重判据，复用缓冲）
        bool have_last = false;      // 是否已有上一条记录（首条必视为新 key）
        size_t total_written = 0;    // 已写出记录条数（统计用）
        // 联动不变量（compaction 原语的核心）：
        //   归并丢弃墓碑（seq T）时，必须同时丢弃 seq <= T 的旧 merge operand——
        //   否则墓碑回收后 operand 残留，导致已删除的 key 复活（正确性 bug）。
        // 本 map 记录「被丢弃墓碑的 key → 最大墓碑 seq」，meta 传递时按此过滤
        // operand；seq > T 的 operand（墓碑之后新 Merge）仍保留。
        std::map<std::string, uint64_t> dropped_tombstone_keys;
        // Put 覆盖不变量：归并输出的最新数据区记录（Put/Delete，seq P）会覆盖 seq <= P 的
        // 旧 operand。无快照最底层（is_bottommost && snaps.empty()）可安全丢弃这些 operand，
        // 其余场景保守保留（快照读可能需要）。此 map 记录「输出 key → 最新数据区记录 seq」。
        std::map<std::string, uint64_t> latest_data_seq;
        // CP-D4: meta 分摊——输入 SST 的 range tombstone / merge operand 只收集
        // 一次（原先每次 finalize 重复收集，且全部写进首个输出文件，首文件区间
        // 被全部 meta key 撑大、与后续输出文件重叠，L1 二分查找退化为线性扫）。
        // 现把 operand 按 user key 归属分摊到对应数据输出文件；range tombstone
        // 的 [begin,end) 跨度可能覆盖多个输出文件且不可拆分，仍整体写入首个
        // 输出文件。读路径（meta_query.h / db_iterator.cpp）跨全部 has_meta
        // 文件聚合并按全局 seq 排序，meta 的物理分布不影响读结果。
        std::vector<RangeTombstone> all_rts;
        std::vector<MergeOperand> all_mos;
        for (const auto& reader : readers) {
            if (!reader) continue;
            const auto* rts = reader->MetaRangeTombstones();
            if (rts) all_rts.insert(all_rts.end(), rts->begin(), rts->end());
            const auto* mos = reader->MetaMergeOperands();
            if (mos) all_mos.insert(all_mos.end(), mos->begin(), mos->end());
        }
        std::sort(all_rts.begin(), all_rts.end(),
            [](const RangeTombstone& a, const RangeTombstone& b) {
                return a.begin_key < b.begin_key;
            });
        std::sort(all_mos.begin(), all_mos.end(),
            [](const MergeOperand& a, const MergeOperand& b) {
                if (a.user_key != b.user_key) return a.user_key < b.user_key;
                return a.seq > b.seq;
            });
        // Q4 根因治理：去重 (user_key, seq) 完全相同的 merge operand。seq 是
        // 全库唯一的写序号（同一 (key,seq) 必是同一次操作的同一 operand），
        // 历史版本曾把同一 operand 复制到多个 SST，合并后若不在此去重，输出
        // meta block 会含重复序列，被 MetaBlockReader::Parse 的「同 key seq 严格
        // 降序」判 corruption，导致输出 reopen 失败、compaction 确定性回滚卡死。
        // 排序已使相同 (key,seq) 相邻，unique 只删相邻重复，O(n)。
        all_mos.erase(std::unique(all_mos.begin(), all_mos.end(),
            [](const MergeOperand& a, const MergeOperand& b) {
                return a.user_key == b.user_key && a.seq == b.seq;
            }), all_mos.end());
        bool rts_written = false;   // rt 整体只写首个输出文件（一次即清）
        size_t mo_idx = 0;          // all_mos 消费游标（key 升序单调推进）

        // B.3: 快照保留游标——active_snapshots 升序；snap_idx 指向「尚未被
        // 任何已保留记录覆盖」的最大快照下标+1（初始 = snaps.size()）。
        // 弹出记录 seq 递减：snaps[snap_idx-1] >= seq 时该快照可见本条
        // （seq <= 快照值的最新记录），必须保留，游标随后前移（向小）；
        // 一条记录可覆盖多个快照（while 连续推进）。snaps[snap_idx-1] < seq
        // 时更小的快照也都 < seq（升序），本组剩余记录不再被任何快照需要。
        // 无快照时列表为空，下方判定整体短路，行为与原逻辑逐字节一致。
        const std::vector<uint64_t>& snaps = input.active_snapshots;
        size_t snap_idx = snaps.size();

        // finalize_output: 收尾当前输出 SST——有记录则 Finish（写尾部元数据
        // + fsync）并登记元数据到 outputs；空文件（记录全被去重/墓碑丢弃）
        // 则删除，NotFound 容忍（可能根本没落过盘）。
        // is_final=true 表示归并主循环已结束的最后一次收尾：消费全部剩余
        // operand（含 user key 超出全部数据 key 的 meta-only 键）。
        // CP-D4 meta 分摊正确性依据：
        //   ① 读路径（meta_query.h）跨全部 has_meta 文件聚合并按全局 seq
        //      排序，operand 的物理文件分布不影响读结果；
        //   ② 切分只发生在 user key 边界，finalize(false) 时本文件末数据
        //      key 之前的全部数据记录已处理完毕——latest_data_seq /
        //      dropped_tombstone_keys 对归属本文件的 operand key 已完整，
        //      丢弃判定与原「集中首文件」口径一致或更精确（原实现首文件
        //      finalize 时后续 key 尚未归并，只能保守全留）；
        //   ③ range tombstone 的 [begin,end) 跨度不可拆分，仍整体写入首个
        //      输出文件（rts_written 一次即清），其区间扩张是残留重叠的
        //      唯一来源；无 rt 时输出文件区间互不重叠。
        auto finalize_output = [&](bool is_final) -> Status {
            // 分支: 空输出 → 删文件不登记（避免 MANIFEST 出现零记录 SST）。
            const bool had_data_entries = out_has_entry;
            bool output_has_meta = false;
            // Q5 数据/元数据范围分离：meta 区（rt/mo）的 user-key 覆盖范围单独
            // 记录，不再扩张 out_smallest/out_largest（数据范围）。这样有数据
            // 的文件的层 disjoint 判定只用数据范围，宽 rt 跨文件不再造成层重叠。
            std::string meta_smallest_user;
            std::string meta_largest_user;
            // 先捕获本文件末数据 user key：operand 归属必须以真实数据边界为准，
            // 否则会认领属于后续文件归并阶段的 key（meta 范围不再扩 out_largest）。
            std::string last_data_uk;
            if (had_data_entries) {
                const Slice uk = UserKeyOf(Slice(out_largest));
                last_data_uk.assign(uk.data(), uk.size());
            }
            {
                // 登记 meta key：更新 meta 覆盖范围；仅 meta-only 文件（无数据）
                // 才用 meta 范围作为文件范围（回退，保证可排序）。
                auto include_meta_key = [&](const std::string& key, uint64_t seq) {
                    if (meta_smallest_user.empty() ||
                        CompareUserKeys(Slice(key), Slice(meta_smallest_user)) < 0)
                        meta_smallest_user = key;
                    if (meta_largest_user.empty() ||
                        CompareUserKeys(Slice(key), Slice(meta_largest_user)) > 0)
                        meta_largest_user = key;
                    if (!had_data_entries) {
                        const std::string low = MakeInternalKey(
                            key, kMaxSequenceNumber, ValueType::kValue);
                        const std::string high = MakeInternalKey(
                            key, 0, ValueType::kDeletion);
                        if (!out_has_entry) {
                            out_smallest = low;
                            out_largest = high;
                            out_has_entry = true;
                        }
                        else {
                            if (CompareUserKeys(UserKeyOf(Slice(out_smallest)), Slice(key)) > 0)
                                out_smallest = low;
                            if (CompareUserKeys(UserKeyOf(Slice(out_largest)), Slice(key)) < 0)
                                out_largest = high;
                        }
                    }
                    if (seq > out_max_seq) out_max_seq = seq;
                };
                // range tombstone：整体写入首个输出文件（含首文件为空的
                // meta-only 场景，与原实现一致）。all_rts 本体不清空——
                // 后续文件丢弃 operand 时仍需扫描 rt 遮蔽。
                if (!rts_written) {
                    rts_written = true;
                    if (!all_rts.empty()) {
                        for (const auto& rt : all_rts) {
                            include_meta_key(rt.begin_key, rt.seq);
                            include_meta_key(rt.end_key, rt.seq);
                        }
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            for (const auto& rt : all_rts)
                                builder->AddRangeTombstone(rt.begin_key, rt.end_key, rt.seq);
                        }
                        output_has_meta = true;
                    }
                }
                // operand 归属：消费 user key <= 本文件末数据 key 的 pending
                // operand（游标单调推进，前一文件已消费更小 key）；末次收尾
                // 消费全部剩余。空中间文件（无数据边界）不认领 operand，
                // 留给后续文件，保证不重不漏。
                size_t mo_end = mo_idx;
                if (is_final) {
                    mo_end = all_mos.size();
                }
                else if (had_data_entries) {
                    while (mo_end < all_mos.size() &&
                        CompareUserKeys(Slice(all_mos[mo_end].user_key), Slice(last_data_uk)) <= 0)
                        ++mo_end;
                }
                if (mo_end > mo_idx) {
                    // 区间扩张覆盖本文件认领的全部 operand（含随后被丢弃的，
                    // 与原实现同口径——保守扩界不影响正确性）。
                    for (size_t i = mo_idx; i < mo_end; ++i)
                        include_meta_key(all_mos[i].user_key, all_mos[i].seq);
                    // 无快照最底层才可安全丢弃被覆盖的 operand 并做 PartialMerge 合并；
                    // 其余场景（有活跃快照/非最底层）operand 必须原样保留（快照读可能需要）。
                    const bool can_drop = input.is_bottommost && snaps.empty();
                    // 逐 key 处理：过滤被覆盖的 operand + PartialMerge 合并。
                    for (size_t i = mo_idx; i < mo_end; ) {
                        const std::string& key = all_mos[i].user_key;
                        size_t j = i;
                        while (j < mo_end && all_mos[j].user_key == key) ++j;
                        // [i, j) 是同 key 的 operand（seq 降序，新→旧）。
                        // 丢弃下界：最新数据区记录（Put/Delete）与丢弃墓碑的最大 seq，
                        // seq <= 下界的 operand 已被覆盖/删除，可安全丢弃。
                        uint64_t drop_below = 0;
                        if (can_drop) {
                            auto d = latest_data_seq.find(key);
                            if (d != latest_data_seq.end()) drop_below = d->second;
                            auto t = dropped_tombstone_keys.find(key);
                            if (t != dropped_tombstone_keys.end() && t->second > drop_below)
                                drop_below = t->second;
                            // range tombstone 遮蔽：覆盖 key 的 tombstone（seq > operand seq）
                            // 同样删除旧 operand，一并纳入丢弃下界（与读路径口径一致）。
                            for (const auto& rt : all_rts) {
                                if (Slice(rt.begin_key).compare(key) <= 0 &&
                                    Slice(rt.end_key).compare(key) > 0 &&
                                    rt.seq > drop_below) {
                                    drop_below = rt.seq;
                                }
                            }
                        }
                        std::vector<MergeOperand> kept;
                        kept.reserve(j - i);
                        for (size_t k = i; k < j; ++k) {
                            if (can_drop && all_mos[k].seq <= drop_below) continue;
                            assert(!can_drop || all_mos[k].seq > drop_below);
                            kept.push_back(all_mos[k]);
                        }
                        if (kept.empty()) { i = j; continue; }
                        // PartialMerge：仅在 can_drop 时合并（此时 kept 全是最新数据区记录
                        // 之后的同一链，不会被 Put/Delete 分隔），从最旧向最新两两合并。
                        if (can_drop && merge_op && kept.size() > 1) {
                            std::string cur = kept.back().operand;
                            bool all_merged = true;
                            for (size_t k = kept.size() - 1; k > 0; --k) {
                                std::string tmp;
                                if (merge_op->PartialMerge(cur, kept[k - 1].operand, &tmp)) {
                                    cur = std::move(tmp);
                                } else {
                                    all_merged = false;
                                    break;
                                }
                            }
                            if (all_merged) {
                                // 合并后 seq 用最大的（最新），保持 newest-wins 语义。
                                {
                                    ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                        phase_metrics_.enabled);
                                    builder->AddMergeOperand(key, cur, kept.front().seq);
                                }
                                output_has_meta = true;
                                i = j;
                                continue;
                            }
                        }
                        // 不合并（无 merge_op / PartialMerge 不支持 / 有快照）：原样写（seq 降序）。
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            for (const auto& mo : kept)
                                builder->AddMergeOperand(mo.user_key, mo.operand, mo.seq);
                        }
                        output_has_meta = true;
                        i = j;
                    }
                    mo_idx = mo_end;
                }
            }
            if (!had_data_entries && !output_has_meta) {
                builder.reset();
                Status empty_st = FileSystem::Default()->DeleteFile(out_path);
                return empty_st.IsNotFound() ? Status::OK() : empty_st;
            }
            Status st;
            {
                ScopedDurationRecorder output_finish_timer(phase_metrics_.output_finish,
                    phase_metrics_.enabled);
                st = builder->FinishUnsynced();
            }
            if (st.ok()) {
                ScopedDurationRecorder output_sync_timer(phase_metrics_.output_sync,
                    phase_metrics_.enabled);
                st = builder->SyncAndClose();
            }
            if (!st.ok()) return st;
            VersionEdit::FileMeta m;
            m.level = input.to_level;
            m.file_number = out_number;
            m.smallest_ikey = out_smallest;
            m.largest_ikey = out_largest;
            m.file_size = builder->ApproxSize();
            // C3 tag6：文件内实际写入记录的最大序列号。
            m.last_sequence = out_max_seq;
            m.has_last_sequence = true;
            // Q5：meta 覆盖范围单独持久化（tag10），供 Overlapping 并集选文件。
            m.meta_smallest_user = meta_smallest_user;
            m.meta_largest_user = meta_largest_user;
            outputs->push_back(std::move(m));
            return Status::OK();
            };

        // 4.1：min-heap k 路归并。comparator 返回 true 表示 a 优先级低于 b。
        // 先比 internal key（升序），相等时取下标更小者，精确复现原线性扫描
        // 「严格 <0 才更新 best」的平局规则，保证弹出顺序逐条一致。
        // 比较器读迭代器 live key：被弹出的迭代器已离开堆，Next() 只改动它自己，
        // 堆内其余成员的 key 在 push/pop 期间稳定，无需快照拷贝。
        struct HeapCand {
            TableReader::Iterator* it;
            int idx;
        };
        struct HeapCmp {
            const std::vector<Cand>* cands;
            bool operator()(const HeapCand& a, const HeapCand& b) const {
                int r = CompareInternal((*cands)[a.idx].it->Key(),
                    (*cands)[b.idx].it->Key());
                if (r != 0) return r > 0;
                return a.idx > b.idx;
            }
        };
        std::priority_queue<HeapCand, std::vector<HeapCand>, HeapCmp> heap(
            HeapCmp{ &cands });
        // use_heap: 4.1 开关分派——true（默认）走 min-heap O(log k)，false
        // 走原线性扫描 O(k)，线性路径逐字保留作 A/B 对照与回退保险。
        const bool use_heap = opt.compaction_heap_merge;
        // 分支: 堆路径先把所有有效迭代器入堆（空文件迭代器不入堆）。
        if (use_heap) {
            // 循环: 逐个候选入堆；仅 Valid（还有记录）者参与归并。
            for (size_t i = 0; i < cands.size(); ++i)
                if (cands[i].it->Valid())
                    heap.push(HeapCand{ cands[i].it.get(), static_cast<int>(i) });
        }

        // 循环: 归并主循环——每轮弹出全局最小 internal key 的一条记录，
        // 去重/丢弃判定后写入当前输出；终止条件：堆空（堆路径）或所有
        // 迭代器耗尽（线性路径 best<0），即全部输入消费完毕。
        while (true) {
            int best = -1;  // 本轮胜出候选下标（-1 = 全部耗尽）
            // 分支: 堆路径 O(log k) 取最小；堆空即归并结束。
            if (use_heap) {
                if (heap.empty()) break;
                best = heap.top().idx;
                heap.pop();
            }
            else {
                // 分支: 线性路径（默认）——O(k) 扫全部候选找最小 key；
                // 严格 <0 才更新 best，平局取先见（下标更小）者。
                // 循环: 遍历候选，跳过耗尽者，逐个比较取最小。
                for (size_t i = 0; i < cands.size(); ++i) {
                    if (!cands[i].it->Valid()) continue;
                    if (best < 0) { best = static_cast<int>(i); continue; }
                    if (CompareInternal(cands[i].it->Key(),
                        cands[best].it->Key()) < 0)
                        best = static_cast<int>(i);
                }
                if (best < 0) break;
            }

            auto& c = *cands[best].it;
            // 4.2：用 Slice 比较 user key 是否变化，仅在变化时 assign 复用缓冲，
            // 消除原每记录一次 UserKeyOf(...).ToString() 的堆分配。
            Slice uk = UserKeyOf(c.Key());
            bool new_user_key = (!have_last ||
                CompareUserKeys(uk, Slice(last_user_key)) != 0);

            // 分支: 新 user key 的第一条（seq 最大 = 最新版本）才更新去重
            // 基准；同 key 后续旧版本 new_user_key=false，直接跳过写入。
            if (new_user_key) {
                have_last = true;
                last_user_key.assign(uk.data(), uk.size());
                // B.3: 组切换重置快照游标（每个 user key 独立判定保留）。
                snap_idx = snaps.size();

                // 分支: 当前输出已达 max_file_size → 定型并开新文件。
                // 关键: 切分只发生在 user key 边界——同一 user key 的记录
                // 不会被切进两个输出文件，保持输出文件区间语义简单。
                if (builder->ApproxSize() >= opt.max_file_size) {
                    Status st = finalize_output(false);
                    if (!st.ok()) {
                        cleanup_outputs();
                        return st;
                    }

                    // 为新输出取号建 builder；失败走统一清理兜底。
                    alloc_st = allocate_file_number(&out_number);
                    if (!alloc_st.ok()) {
                        cleanup_outputs();
                        return alloc_st;
                    }
                    out_path = output_dir + "/" + std::to_string(out_number) + ".sst";
                    {
                        ScopedDurationRecorder output_open_timer(phase_metrics_.output_open,
                            phase_metrics_.enabled);
                        builder = std::make_unique<TableBuilder>(out_path, opt);
                    }
                    builder->SetRateLimiter(rate_limiter_);   // C.2 后台写限速
                    out_has_entry = false;
                    out_max_seq = 0;  // C3：新输出重新累计
                }
            }

            // 归并丢弃规则（B.3 快照感知）:
            //   ① 新 user key 的最新一条（new_user_key）恒保留候选——值总写；
            //      墓碑在非最底层恒写（更深层可能还有旧值，丢墓碑会让旧值复活）。
            //   ② 旧版本仅当它是某个活跃快照可见的最新版本时才保留：弹出序
            //      seq 递减，从最大快照向小推进，snaps[snap_idx-1] >= seq 即
            //      该快照看本条，保留后游标前移（一条记录可覆盖多个快照）。
            //   ③ 最底层「最新墓碑」保守保留：只要存在任何活跃快照就保留。
            //      精确判据需组内最旧记录 seq（流式归并到组尾才知，而墓碑在
            //      组首须先写出，无法延迟裁决）；多保留墓碑不破坏读正确性
            //      （newest-wins，快照与当前读都只会见到本就正确的 NotFound），
            //      仅暂占空间，待全部快照释放后的归并回收（case5C 验证）。
            //      非最新墓碑仍由 ② 的游标精确判定，不受本条影响。
            //   ④ 无活跃快照（snaps 空）时 ②③ 整体短路，退化为原规则：只留
            //      最新版、最底层丢墓碑——输出逐字节一致（test_p1 case6 守护）。
            const uint64_t cur_seq = SeqOf(c.Key());
            bool snapshot_kept = false;   // 本条是否被某活跃快照要求保留（旧版本判据）
            while (snap_idx > 0 && snaps[snap_idx - 1] >= cur_seq) {
                snapshot_kept = true;
                --snap_idx;
            }
            if (new_user_key || snapshot_kept) {
                // 记录最新数据区记录 seq（meta 传递时据此丢弃被覆盖的 operand）。
                if (new_user_key) {
                    latest_data_seq[std::string(uk.data(), uk.size())] = cur_seq;
                }
                // 分支: 值记录 → 写入并维护输出区间边界。
                if (c.Type() == ValueType::kValue) {
                    // Compaction Filter：仅对最新版本（new_user_key）裁决，
                    // 返回 true = 丢弃（不写入输出）。旧版本（snapshot_kept）不触碰。
                    const bool snapshot_needs_value = new_user_key &&
                        std::any_of(snaps.begin(), snaps.end(),
                            [cur_seq](uint64_t snap) { return snap >= cur_seq; });
                    // CP-D2: 用户 Filter 回调可能抛异常——就地捕获、清理全部
                    // 输出并返回 IOError，不让异常逃逸出归并执行器（否则
                    // 半成品文件残留且调用方只见异常不见错误码）。
                    bool filtered = false;
                    if (new_user_key && !snapshot_needs_value && opt.compaction_filter) {
                        try {
                            filtered = opt.compaction_filter->Filter(
                                input.to_level, uk, c.Value());
                        }
                        catch (const std::exception& e) {
                            std::fprintf(stderr,
                                "[Compaction] filter threw: %s\n", e.what());
                            cleanup_outputs();
                            return Status::IOError("compaction filter threw");
                        }
                        catch (...) {
                            std::fprintf(stderr, "[Compaction] filter threw\n");
                            cleanup_outputs();
                            return Status::IOError("compaction filter threw");
                        }
                    }
                    if (!filtered) {
                        if (!out_has_entry) {
                            out_smallest.assign(c.Key().data(), c.Key().size());
                            out_has_entry = true;
                        }
                        out_largest.assign(c.Key().data(), c.Key().size());
                        if (cur_seq > out_max_seq) out_max_seq = cur_seq;  // C3
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            builder->Add(c.Key(), c.Value());
                        }
                        ++total_written;
                    }
                    else if (!input.is_bottommost || !snaps.empty()) {
                        // filter 丢弃属于逻辑删除。仅当本次归并位于最底层且没有
                        // 活跃快照时才不保留墓碑；否则保留墓碑，
                        // 以免输入之外的旧值重新出现。
                        const std::string tombstone_ikey = MakeInternalKey(
                            std::string(uk.data(), uk.size()), cur_seq,
                            ValueType::kDeletion);
                        if (!out_has_entry) {
                            out_smallest = tombstone_ikey;
                            out_has_entry = true;
                        }
                        out_largest = tombstone_ikey;
                        if (cur_seq > out_max_seq) out_max_seq = cur_seq;
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            builder->Add(Slice(tombstone_ikey), Slice());
                        }
                        ++total_written;
                    }
                }
                // 分支: 删除标记——非最底层保留继续下传；最底层存在任何活跃
                // 快照即保守保留（见上方规则 ③），无快照时丢弃（原逻辑）。
                else {
                    if (!input.is_bottommost || !snaps.empty()) {
                        if (!out_has_entry) {
                            out_smallest.assign(c.Key().data(), c.Key().size());
                            out_has_entry = true;
                        }
                        out_largest.assign(c.Key().data(), c.Key().size());
                        if (cur_seq > out_max_seq) out_max_seq = cur_seq;  // C3
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            builder->Add(c.Key(), c.Value());
                        }
                        ++total_written;
                    }
                    else {
                        // 最底层 + 无快照丢弃墓碑：记录 key→seq，meta 传递时丢弃旧 operand。
                        std::string uk_str(uk.data(), uk.size());
                        auto& v = dropped_tombstone_keys[uk_str];
                        if (cur_seq > v) v = cur_seq;
                    }
                }
            }
            // 推进胜出迭代器；出错立即清理全部输出并返回（不留半成品）。
            {
                ScopedDurationRecorder input_timer(phase_metrics_.input_read,
                    phase_metrics_.enabled);
                c.Next();
            }
            if (!c.status().ok()) {
                Status st = c.status();
                cleanup_outputs();
                return st;
            }
            // 分支: 堆路径——推进后仍有记录则重新入堆参与下一轮竞争；
            // 线性路径无需维护堆，下一轮重扫即可。
            if (use_heap && c.Valid())
                heap.push(HeapCand{ &c, best });
        }

        // 收尾最后一个输出文件（is_final=true：消费全部剩余 operand，含
        // user key 超出全部数据 key 的 meta-only 键）；失败清理全部已产出文件。
        Status st = finalize_output(true);
        if (!st.ok()) cleanup_outputs();
        return st;
    }

    // ============================================================================
    // Subcompaction：分区并行归并（L0→L1 唯一加速手段——L0 文件 key 重叠，
    // 不能多任务并行，只能按 key 分段）。
    // ============================================================================
    Status SyncCompactionIO::RunSubcompaction(
        const CompactionPolicy::Input& input,
        const std::vector<std::shared_ptr<TableReader>>& readers,
        const std::string& output_dir,
        const std::function<Status(uint64_t*)>& allocate_file_number,
        const Options& opt,
        const MergeOperator* merge_op,
        std::vector<VersionEdit::FileMeta>* outputs) {
        const int nsub = std::max(2, std::min(opt.subcompaction_threads, 32));
        outputs->clear();

        // 1. 边界采样：每个 reader 的首条 user key，排序取 N-1 个等分点。
        //    分区边界不必是精确等分（性能近似即可），正确性只依赖「每段
        //    [start,end) 不重不漏地覆盖全局 key 空间」。
        std::vector<std::string> bounds;
        for (const auto& r : readers) {
            if (!r) continue;
            ScopedDurationRecorder input_timer(phase_metrics_.input_read,
                phase_metrics_.enabled);
            TableReader::Iterator it(r.get());
            if (it.Valid() && it.status().ok()) {
                Slice uk0 = UserKeyOf(it.Key());
                bounds.push_back(std::string(uk0.data(), uk0.size()));
            }
        }
        if (bounds.empty()) {
            // 仅含元数据的 SST 在数据迭代器中没有键，但仍携带
            // Merge operand / range tombstone；串行路径的收尾会保留它们。
            return Run(input, readers, output_dir, allocate_file_number,
                opt, merge_op, outputs);
        }
        // meta 预热：EnsureMetaLoaded 用 call_once 保证并发首次访问安全。
        // 在启动各分段 worker 之前预热输入 meta，使其复用
        // 已解析的不可变 vector，避免首次读取时争用。
        for (const auto& r : readers) {
            if (!r) continue;
            (void)r->MetaRangeTombstones();
            (void)r->MetaMergeOperands();
        }
        std::sort(bounds.begin(), bounds.end());
        std::vector<std::string> pivots;
        for (int i = 1; i < nsub; ++i) {
            size_t at = static_cast<size_t>(bounds.size()) * static_cast<size_t>(i) /
                static_cast<size_t>(nsub);
            if (at >= bounds.size()) at = bounds.size() - 1;
            pivots.push_back(bounds[at]);
        }
        pivots.erase(std::unique(pivots.begin(), pivots.end()), pivots.end());
        if (pivots.empty()) {
            // 无有效分界（所有 reader 首 key 相同）→ 退化串行。
            return Run(input, readers, output_dir, allocate_file_number, opt,
                merge_op, outputs);
        }

        // 2. 每段并行归并。线程创建只是性能优化：资源不足时由调用线程
        //    执行剩余分段。所有 worker 均 noexcept，避免异常逃逸到线程入口。
        struct Seg { Status st; std::vector<VersionEdit::FileMeta> metas; };
        std::vector<Seg> segs(pivots.size() + 1);
        std::vector<std::thread> ts;
        auto run_segment = [&](size_t i) noexcept {
            try {
                const bool has_seg_start = i != 0;
                const std::string seg_start = has_seg_start ? pivots[i - 1] : std::string();
                const bool has_seg_end = i + 1 != segs.size();
                const std::string seg_end = has_seg_end ? pivots[i] : std::string();
                segs[i].st = MergeOneSegment(input, readers, output_dir,
                    allocate_file_number, opt, merge_op,
                    has_seg_start, seg_start, has_seg_end, seg_end,
                    &segs[i].metas);
            }
            catch (const std::exception& e) {
                std::fprintf(stderr, "[Compaction] subcompaction segment %zu failed: %s\n",
                    i, e.what());
                segs[i].st = Status(Code::kIOError);
            }
            catch (...) {
                std::fprintf(stderr, "[Compaction] subcompaction segment %zu failed\n", i);
                segs[i].st = Status(Code::kIOError);
            }
        };

        size_t next_segment = 0;
        try {
            ts.reserve(segs.size());
            for (; next_segment < segs.size(); ++next_segment) {
                const size_t index = next_segment;
                try {
                    ts.emplace_back([&run_segment, index] { run_segment(index); });
                }
                catch (const std::exception& e) {
                    std::fprintf(stderr,
                        "[Compaction] subcompaction worker creation failed at segment %zu; "
                        "remaining segments will run inline: %s\n", index, e.what());
                    break;
                }
                catch (...) {
                    std::fprintf(stderr,
                        "[Compaction] subcompaction worker creation failed at segment %zu; "
                        "remaining segments will run inline\n", index);
                    break;
                }
            }
        }
        catch (...) {
            // reserve 在启动任何 worker 之前失败；继续回退到内联执行。
        }

        for (; next_segment < segs.size(); ++next_segment)
            run_segment(next_segment);
        for (auto& t : ts) {
            if (t.joinable()) t.join();
        }
        // 3. 按段顺序汇总输出（段间 key 有序，输出可直接按序提交 L1）。
        // CP-D1: 任一段失败即整体失败——先删除所有段已产出的输出文件
        //（含失败段自清理后仍可能残留的定型文件），再清空 outputs，
        // 兑现 Run 契约「失败时清理全部半成品、调用方不提交半成品
        // VersionEdit」。删除失败忽略（Recover 会清孤儿 SST）。
        Status first_err;
        for (auto& s : segs) {
            if (!s.st.ok() && first_err.ok()) first_err = s.st;
        }
        if (!first_err.ok()) {
            for (auto& s : segs) {
                for (const auto& m : s.metas) {
                    (void)FileSystem::Default()->DeleteFile(output_dir + "/" +
                        std::to_string(m.file_number) + ".sst");
                }
                s.metas.clear();
            }
            outputs->clear();
            return first_err;
        }
        for (auto& s : segs) {
            for (auto& m : s.metas) outputs->push_back(std::move(m));
        }
        return Status::OK();
    }

    // 单段归并：与 SyncCompactionIO::Run 主循环同构；显式边界标志允许
    // 空字符串作为合法 user key，不再与无界分区哨兵冲突。
    // 元数据归属（CP-D4 分摊）：merge operand 按 user key 落入段 key 窗口
    // [seg_start, seg_end) 归属到对应段的输出文件（段窗口不重不漏覆盖全
    // key 空间，故每条 operand 恰好写一次）；range tombstone 的 [begin,end)
    // 跨度不可拆分，仍整体写入首个 key-range segment。各 segment 的数据
    // key map 仅覆盖本段，无法证明跨段 Put/Delete 不分隔 operand 链——所有
    // operand 原样保留（can_drop 恒 false）且不做 PartialMerge。bottommost
    // Delete 仅在快照需要，或其 sequence 晚于某个旧 operand 时保留为屏障，
    // 避免 no-base FullMerge 复活旧值（屏障判定用全量 oldest_operand_seq_by_key，
    // 与 operand 分摊到哪个段无关）。读路径跨全部 has_meta 文件按全局 seq
    // 聚合（meta_query.h），operand 物理分布不影响读结果。
    Status SyncCompactionIO::MergeOneSegment(
        const CompactionPolicy::Input& input,
        const std::vector<std::shared_ptr<TableReader>>& readers,
        const std::string& output_dir,
        const std::function<Status(uint64_t*)>& allocate_file_number,
        const Options& opt,
        const MergeOperator* merge_op,
        bool has_seg_start, const std::string& seg_start,
        bool has_seg_end, const std::string& seg_end,
        std::vector<VersionEdit::FileMeta>* outputs) {
        struct Cand { std::unique_ptr<TableReader::Iterator> it; };
        std::vector<Cand> cands;
        cands.reserve(readers.size());
        for (auto& r : readers) {
            if (!r) continue;
            {
                ScopedDurationRecorder input_timer(phase_metrics_.input_read,
                    phase_metrics_.enabled);
                cands.push_back({ std::make_unique<TableReader::Iterator>(r.get()) });
            }
            if (!cands.back().it->status().ok())
                return cands.back().it->status();
            if (has_seg_start) {
                ScopedDurationRecorder input_timer(phase_metrics_.input_read,
                    phase_metrics_.enabled);
                cands.back().it->Seek(Slice(seg_start));
            }
        }

        uint64_t out_number = 0;
        std::string out_path;
        Status alloc_st = allocate_file_number(&out_number);
        if (!alloc_st.ok()) return alloc_st;
        out_path = output_dir + "/" + std::to_string(out_number) + ".sst";
        std::unique_ptr<TableBuilder> builder;
        {
            ScopedDurationRecorder output_open_timer(phase_metrics_.output_open,
                phase_metrics_.enabled);
            builder = std::make_unique<TableBuilder>(out_path, opt);
        }
        builder->SetRateLimiter(rate_limiter_);
        auto cleanup_outputs = [&] {
            builder.reset();
            (void)FileSystem::Default()->DeleteFile(out_path);
            for (const auto& output : *outputs)
                (void)FileSystem::Default()->DeleteFile(output_dir + "/" +
                    std::to_string(output.file_number) + ".sst");
            outputs->clear();
        };
        std::string out_smallest, out_largest;
        bool out_has_entry = false;
        uint64_t out_max_seq = 0;
        std::string last_user_key;
        bool have_last = false;
        size_t total_written = 0;
        std::map<std::string, uint64_t> dropped_tombstone_keys;
        std::map<std::string, uint64_t> latest_data_seq;
        // CP-D4: operand 归入其 user key 所属的分段，
        // 不再集中放入首段。最老 sequence 仍按全局统计，
        // 因此各段在需要阻断更早的 operand 时都能保留最底层的 Delete，
        // 无论该 operand 存放在哪个分段。
        std::map<std::string, uint64_t> oldest_operand_seq_by_key;
        for (const auto& reader : readers) {
            if (!reader) continue;
            const auto* operands = reader->MetaMergeOperands();
            if (!operands) continue;
            for (const auto& operand : *operands) {
                auto [it, inserted] = oldest_operand_seq_by_key.emplace(
                    operand.user_key, operand.seq);
                if (!inserted && operand.seq < it->second)
                    it->second = operand.seq;
            }
        }
        // CP-D4: 输入 meta 只收集一次（原先每次 finalize 重复收集）。
        // operand 按 user key 归属本段窗口 [seg_start, seg_end)——段窗口
        // 不重不漏覆盖全 key 空间（首段无下界、末段无上界），每条 operand
        // 恰好被一个段认领；rt 跨度不可拆分，仍整体写入首段。
        std::vector<RangeTombstone> all_rts;
        std::vector<MergeOperand> all_mos;
        for (const auto& reader : readers) {
            if (!reader) continue;
            const auto* rts = reader->MetaRangeTombstones();
            if (rts) all_rts.insert(all_rts.end(), rts->begin(), rts->end());
            const auto* mos = reader->MetaMergeOperands();
            if (mos) all_mos.insert(all_mos.end(), mos->begin(), mos->end());
        }
        std::sort(all_rts.begin(), all_rts.end(),
            [](const RangeTombstone& a, const RangeTombstone& b) {
                return a.begin_key < b.begin_key;
            });
        std::sort(all_mos.begin(), all_mos.end(),
            [](const MergeOperand& a, const MergeOperand& b) {
                if (a.user_key != b.user_key) return a.user_key < b.user_key;
                return a.seq > b.seq;
            });
        // 本段认领的 operand 区间 [seg_mo_begin, seg_mo_end)：与主循环的
        // Seek(seg_start) / uk >= seg_end 停止判定同口径（含下界、不含上界）。
        size_t seg_mo_begin = 0;
        size_t seg_mo_end = all_mos.size();
        if (has_seg_start) {
            seg_mo_begin = static_cast<size_t>(std::lower_bound(
                all_mos.begin(), all_mos.end(), seg_start,
                [](const MergeOperand& m, const std::string& k) {
                    return CompareUserKeys(Slice(m.user_key), Slice(k)) < 0;
                }) - all_mos.begin());
        }
        if (has_seg_end) {
            seg_mo_end = static_cast<size_t>(std::lower_bound(
                all_mos.begin(), all_mos.end(), seg_end,
                [](const MergeOperand& m, const std::string& k) {
                    return CompareUserKeys(Slice(m.user_key), Slice(k)) < 0;
                }) - all_mos.begin());
        }
        size_t mo_idx = seg_mo_begin;   // 段内文件分摊游标（单调推进）
        bool rts_written = false;       // rt 整体只写首段首个输出文件
        const std::vector<uint64_t>& snaps = input.active_snapshots;
        size_t snap_idx = snaps.size();

        // is_final=true：段归并结束的最后一次收尾，消费本段窗口内全部剩余
        // operand（含无数据记录的 meta-only 键，产出 meta-only 输出文件）。
        auto finalize_output = [&](bool is_final) -> Status {
            const bool had_data_entries = out_has_entry;
            bool output_has_meta = false;
            // Q5 数据/元数据范围分离：meta 覆盖范围单独记录，不再扩张数据范围。
            std::string meta_smallest_user;
            std::string meta_largest_user;
            // 先捕获末数据 user key：operand 归属必须以真实数据边界为准。
            std::string last_data_uk;
            if (had_data_entries) {
                const Slice uk = UserKeyOf(Slice(out_largest));
                last_data_uk.assign(uk.data(), uk.size());
            }
            {
                // 登记 meta key：更新 meta 覆盖范围；仅 meta-only 文件（无数据）
                // 才用 meta 范围作为文件范围（回退，保证可排序）。
                auto include_meta_key = [&](const std::string& key, uint64_t seq) {
                    if (meta_smallest_user.empty() ||
                        CompareUserKeys(Slice(key), Slice(meta_smallest_user)) < 0)
                        meta_smallest_user = key;
                    if (meta_largest_user.empty() ||
                        CompareUserKeys(Slice(key), Slice(meta_largest_user)) > 0)
                        meta_largest_user = key;
                    if (!had_data_entries) {
                        const std::string low = MakeInternalKey(
                            key, kMaxSequenceNumber, ValueType::kValue);
                        const std::string high = MakeInternalKey(
                            key, 0, ValueType::kDeletion);
                        if (!out_has_entry) {
                            out_smallest = low;
                            out_largest = high;
                            out_has_entry = true;
                        }
                        else {
                            if (CompareUserKeys(UserKeyOf(Slice(out_smallest)), Slice(key)) > 0)
                                out_smallest = low;
                            if (CompareUserKeys(UserKeyOf(Slice(out_largest)), Slice(key)) < 0)
                                out_largest = high;
                        }
                    }
                    if (seq > out_max_seq) out_max_seq = seq;
                };
                // range tombstone：整体写入首个 key-range 段的首个输出文件。
                if (!has_seg_start && !rts_written) {
                    rts_written = true;
                    if (!all_rts.empty()) {
                        for (const auto& rt : all_rts) {
                            include_meta_key(rt.begin_key, rt.seq);
                            include_meta_key(rt.end_key, rt.seq);
                        }
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            for (const auto& rt : all_rts)
                                builder->AddRangeTombstone(rt.begin_key, rt.end_key, rt.seq);
                        }
                        output_has_meta = true;
                    }
                }
                // operand 文件分摊：消费 user key <= 本文件末数据 key 的
                // pending operand（不越过段窗口上界）；末次收尾消费段内全部
                // 剩余。空中间文件不认领，留给后续文件，保证不重不漏。
                size_t mo_end = mo_idx;
                if (is_final) {
                    mo_end = seg_mo_end;
                }
                else if (had_data_entries) {
                    while (mo_end < seg_mo_end &&
                        CompareUserKeys(Slice(all_mos[mo_end].user_key), Slice(last_data_uk)) <= 0)
                        ++mo_end;
                }
                if (mo_end > mo_idx) {
                    for (size_t i = mo_idx; i < mo_end; ++i)
                        include_meta_key(all_mos[i].user_key, all_mos[i].seq);
                    // 段内 latest_data_seq / dropped_tombstone_keys 只覆盖本段
                    // 已归并部分，无法证明其他段/后续文件的 Put/Delete 不分隔
                    // operand 链——全部原样保留（can_drop 恒 false），读路径按
                    // 全局 seq 施加屏障。串行 Run 保留 bottommost 快路径。
                    const bool can_drop = false;
                    for (size_t i = mo_idx; i < mo_end; ) {
                        const std::string& key = all_mos[i].user_key;
                        size_t j = i;
                        while (j < mo_end && all_mos[j].user_key == key) ++j;
                        uint64_t drop_below = 0;
                        if (can_drop) {
                            auto d = latest_data_seq.find(key);
                            if (d != latest_data_seq.end()) drop_below = d->second;
                            auto t = dropped_tombstone_keys.find(key);
                            if (t != dropped_tombstone_keys.end() && t->second > drop_below)
                                drop_below = t->second;
                            for (const auto& rt : all_rts) {
                                if (Slice(rt.begin_key).compare(key) <= 0 &&
                                    Slice(rt.end_key).compare(key) > 0 &&
                                    rt.seq > drop_below)
                                    drop_below = rt.seq;
                            }
                        }
                        std::vector<MergeOperand> kept;
                        kept.reserve(j - i);
                        for (size_t k = i; k < j; ++k) {
                            if (can_drop && all_mos[k].seq <= drop_below) continue;
                            kept.push_back(all_mos[k]);
                        }
                        if (kept.empty()) { i = j; continue; }
                        if (can_drop && merge_op && kept.size() > 1) {
                            std::string cur = kept.back().operand;
                            bool all_merged = true;
                            for (size_t k = kept.size() - 1; k > 0; --k) {
                                std::string tmp;
                                if (merge_op->PartialMerge(cur, kept[k - 1].operand, &tmp))
                                    cur = std::move(tmp);
                                else { all_merged = false; break; }
                            }
                            if (all_merged) {
                                {
                                    ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                        phase_metrics_.enabled);
                                    builder->AddMergeOperand(key, cur, kept.front().seq);
                                }
                                output_has_meta = true;
                                i = j;
                                continue;
                            }
                        }
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            for (const auto& mo : kept)
                                builder->AddMergeOperand(mo.user_key, mo.operand, mo.seq);
                        }
                        output_has_meta = true;
                        i = j;
                    }
                    mo_idx = mo_end;
                }
            }
            if (!had_data_entries && !output_has_meta) {
                builder.reset();
                Status empty_st = FileSystem::Default()->DeleteFile(out_path);
                return empty_st.IsNotFound() ? Status::OK() : empty_st;
            }
            Status st;
            {
                ScopedDurationRecorder output_finish_timer(phase_metrics_.output_finish,
                    phase_metrics_.enabled);
                st = builder->FinishUnsynced();
            }
            if (st.ok()) {
                ScopedDurationRecorder output_sync_timer(phase_metrics_.output_sync,
                    phase_metrics_.enabled);
                st = builder->SyncAndClose();
            }
            if (!st.ok()) return st;
            VersionEdit::FileMeta m;
            m.level = input.to_level;
            m.file_number = out_number;
            m.smallest_ikey = out_smallest;
            m.largest_ikey = out_largest;
            m.file_size = builder->ApproxSize();
            m.last_sequence = out_max_seq;
            m.has_last_sequence = true;
            // Q5：meta 覆盖范围单独持久化（tag10），供 Overlapping 并集选文件。
            m.meta_smallest_user = meta_smallest_user;
            m.meta_largest_user = meta_largest_user;
            outputs->push_back(std::move(m));
            return Status::OK();
        };

        // K 路归并（线性扫描版，与 Run 的线性路径同构；段内 reader 数少，
        // 线性 O(k) 与堆 O(log k) 差异可忽略，保持实现简单）。
        while (true) {
            int best = -1;
            for (size_t i = 0; i < cands.size(); ++i) {
                if (!cands[i].it->Valid()) continue;
                if (best < 0) { best = static_cast<int>(i); continue; }
                if (CompareInternal(cands[i].it->Key(), cands[best].it->Key()) < 0)
                    best = static_cast<int>(i);
            }
            if (best < 0) break;

            auto& c = *cands[best].it;
            // 段终点：user key >= seg_end 的记录属于下一段，停止。
            if (has_seg_end) {
                Slice uk = UserKeyOf(c.Key());
                if (uk.compare(Slice(seg_end)) >= 0) break;
            }
            Slice uk = UserKeyOf(c.Key());
            bool new_user_key = (!have_last ||
                CompareUserKeys(uk, Slice(last_user_key)) != 0);
            if (new_user_key) {
                have_last = true;
                last_user_key.assign(uk.data(), uk.size());
                snap_idx = snaps.size();
                if (builder->ApproxSize() >= opt.max_file_size) {
                    Status st = finalize_output(false);
                    if (!st.ok()) { cleanup_outputs(); return st; }
                    alloc_st = allocate_file_number(&out_number);
                    if (!alloc_st.ok()) { cleanup_outputs(); return alloc_st; }
                    out_path = output_dir + "/" + std::to_string(out_number) + ".sst";
                    {
                        ScopedDurationRecorder output_open_timer(phase_metrics_.output_open,
                            phase_metrics_.enabled);
                        builder = std::make_unique<TableBuilder>(out_path, opt);
                    }
                    builder->SetRateLimiter(rate_limiter_);
                    out_has_entry = false;
                    out_max_seq = 0;
                }
            }
            const uint64_t cur_seq = SeqOf(c.Key());
            bool snapshot_kept = false;
            while (snap_idx > 0 && snaps[snap_idx - 1] >= cur_seq) {
                snapshot_kept = true;
                --snap_idx;
            }
            if (new_user_key || snapshot_kept) {
                if (new_user_key)
                    latest_data_seq[std::string(uk.data(), uk.size())] = cur_seq;
                if (c.Type() == ValueType::kValue) {
                    const bool snapshot_needs_value = new_user_key &&
                        std::any_of(snaps.begin(), snaps.end(),
                            [cur_seq](uint64_t snap) { return snap >= cur_seq; });
                    // CP-D2: 与串行路径同口径——Filter 抛异常就地清理本段
                    // 输出并返回错误，段失败由 RunSubcompaction 汇总清理。
                    bool filtered = false;
                    if (new_user_key && !snapshot_needs_value && opt.compaction_filter) {
                        try {
                            filtered = opt.compaction_filter->Filter(
                                input.to_level, uk, c.Value());
                        }
                        catch (const std::exception& e) {
                            std::fprintf(stderr,
                                "[Compaction] segment filter threw: %s\n", e.what());
                            cleanup_outputs();
                            return Status::IOError("compaction filter threw");
                        }
                        catch (...) {
                            std::fprintf(stderr, "[Compaction] segment filter threw\n");
                            cleanup_outputs();
                            return Status::IOError("compaction filter threw");
                        }
                    }
                    if (!filtered) {
                        if (!out_has_entry) {
                            out_smallest.assign(c.Key().data(), c.Key().size());
                            out_has_entry = true;
                        }
                        out_largest.assign(c.Key().data(), c.Key().size());
                        if (cur_seq > out_max_seq) out_max_seq = cur_seq;
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            builder->Add(c.Key(), c.Value());
                        }
                        ++total_written;
                    }
                    else if (!input.is_bottommost || !snaps.empty()) {
                        // filter 丢弃属于逻辑删除。仅当本次归并位于最底层且没有
                        // 活跃快照时才不保留墓碑；否则保留墓碑，
                        // 以免输入之外的旧值重新出现。
                        const std::string tombstone_ikey = MakeInternalKey(
                            std::string(uk.data(), uk.size()), cur_seq,
                            ValueType::kDeletion);
                        if (!out_has_entry) {
                            out_smallest = tombstone_ikey;
                            out_has_entry = true;
                        }
                        out_largest = tombstone_ikey;
                        if (cur_seq > out_max_seq) out_max_seq = cur_seq;
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            builder->Add(Slice(tombstone_ikey), Slice());
                        }
                        ++total_written;
                    }
                } else {
                    const std::string uk_str(uk.data(), uk.size());
                    const auto older_operand = oldest_operand_seq_by_key.find(uk_str);
                    const bool fences_older_operand =
                        older_operand != oldest_operand_seq_by_key.end() &&
                        older_operand->second < cur_seq;
                    if (!input.is_bottommost || !snaps.empty() || fences_older_operand) {
                        // 仅当快照需要，或为阻止更早的 Merge operand
                        // 被当作无 base 的 FullMerge 重放时，才保留
                        // 最底层的 Delete。其余墓碑仍按通常的最底层
                        // 回收规则处理。
                        if (!out_has_entry) {
                            out_smallest.assign(c.Key().data(), c.Key().size());
                            out_has_entry = true;
                        }
                        out_largest.assign(c.Key().data(), c.Key().size());
                        if (cur_seq > out_max_seq) out_max_seq = cur_seq;
                        {
                            ScopedDurationRecorder output_timer(phase_metrics_.output_build,
                                phase_metrics_.enabled);
                            builder->Add(c.Key(), c.Value());
                        }
                        ++total_written;
                    } else {
                        auto& dropped = dropped_tombstone_keys[uk_str];
                        if (cur_seq > dropped) dropped = cur_seq;
                    }
                }
            }
            {
                ScopedDurationRecorder input_timer(phase_metrics_.input_read,
                    phase_metrics_.enabled);
                c.Next();
            }
            if (!c.status().ok()) {
                Status st = c.status();
                cleanup_outputs();
                return st;
            }
        }

        // 末次收尾：消费本段窗口内全部剩余 operand（含 meta-only 键）。
        Status st = finalize_output(true);
        if (!st.ok()) cleanup_outputs();
        return st;
    }

    // 功能: compaction 有界 read-ahead 入口（pipelined_compaction_io=true 时使用）：
    //       按 32 块窗口预取输入 SST 到私有缓冲，再委托 SyncCompactionIO::Run 归并。
    // 原理: 单轮所有输入 reader 的未消费私有缓冲总预算为 16MiB；超预算尾部块
    //   由 Iterator 同步读取。当前预取在归并前完成，尚未与归并计算并发重叠。
    //   归并逻辑与同步路径完全共用，输出一致。
    // 参数/返回: 与 SyncCompactionIO::Run 完全相同。
    // 线程安全: 每个 compaction 任务独占调用；预取只写共享 block cache
    //   （分片 LRU 自带锁）。
    // 注意: 预取是尽力而为——后端不可用或预取失败仅打 stderr 提示并
    //   降级为同步读，绝不影响归并正确性（cache 未命中会照常读盘）。
    Status PipelinedCompactionIO::Run(const CompactionPolicy::Input& input,
        const std::vector<std::shared_ptr<TableReader>>& readers,
        const std::string& output_dir,
        const std::function<Status(uint64_t*)>& allocate_file_number,
        const Options& opt,
        const MergeOperator* merge_op,
        std::vector<VersionEdit::FileMeta>* outputs) {
        // 分支: 有可用异步后端才预取；无后端（平台不支持/未启用）直接
        // 走同步归并，行为与 SyncCompactionIO 完全一致。
        if (AsyncIOBackend* io = AsyncIOBackend::Default()) {
            // 循环: 逐个输入文件按窗口预取；所有 reader 的私有缓冲合计受
            // 16MiB 上限约束。null reader 跳过（Run 内会统一报参数错误）。
            constexpr size_t kCompactionPrefetchBudgetBytes = 16ull * 1024 * 1024;
            const size_t reader_count = std::max<size_t>(1, readers.size());
            const size_t per_reader_budget =
                kCompactionPrefetchBudgetBytes / reader_count;
            for (const auto& reader : readers) {
                if (!reader) continue;
                reader->EnablePrivatePrefetch(true, per_reader_budget);
                Status st;
                {
                    ScopedDurationRecorder input_timer(phase_metrics_.input_read,
                        phase_metrics_.enabled);
                    st = reader->PrefetchDataBlocks(io);
                }
                // 分支: 预取失败 → 仅提示降级，不中断归并（后续 ReadBlock
                // 未命中会走同步读盘，正确性不受影响）。
                if (!st.ok()) {
                    std::fprintf(stderr,
                        "[pipelined] prefetch degraded to synchronous reads: %s\n",
                        st.ToString().c_str());
                }
            }
        }
        return sync_.Run(input, readers, output_dir, allocate_file_number, opt, merge_op, outputs);
    }

} // namespace lsm
