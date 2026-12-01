#pragma once
// ============================================================================
// BufferedWritableFile：WritableFile 的用户态写缓冲装饰器（P1-1）
//
// 动机：TableBuilder 每写一个 4KiB 数据块要发两次 AppendAt（块体 + 5 字节
// trailer），一个 2MiB 的 SST 约 1500+ 次系统调用。Windows 上每次 AppendAt
// 还要 SetFilePointerEx + WriteFile 两步，开销更高。
//
// 做法：小于缓冲容量的写入先聚合到用户态缓冲，攒满 / Flush / Sync / 析构时
// 一次下发。64KiB 缓冲可把上述 1500+ 次调用折叠到约 32 次。
//
// 不变量：
//   - buffer_ 始终代表文件「逻辑末尾」的一段连续字节，起点是 pending_offset_。
//     因此排空时可以直接用 target_->Append，无需定位。
//   - 非连续 / 覆盖式 AppendAt 会先排空缓冲再直写，排空后不变量重新成立。
//   - Sync() 必须先排空再调 target_->Sync()，否则 fdatasync /
//     FlushFileBuffers 刷不到还在用户态的字节，持久性语义会被破坏。
//   - 大于等于缓冲容量的单次写入直接透传，不做「拷进缓冲再拷出去」的无用搬运。
//
// 平台无关：只依赖 WritableFile 接口，POSIX 与 Windows 共用同一份实现。
// 线程模型：与底层 WritableFile 一致——同一时刻只允许一个线程操作
// （TableBuilder 单线程；WAL 由 leader 串行持有）。本类不额外加锁。
// ============================================================================
#include <cstdio>
#include <memory>
#include <string>
#include <utility>
#include "lsm/env.h"

namespace lsm {

    // WritableFile 装饰器：透明包裹底层文件，小写聚合进用户态缓冲。
    // 接口语义与底层一致，调用方（TableBuilder/WAL）无需感知缓冲存在。
    class BufferedWritableFile final : public WritableFile {
    public:
        // 功能: 包裹底层文件并预留缓冲。
        // 参数: target 底层文件（所有权转入）；buffer_bytes 缓冲容量（字节），
        //   典型 64KiB（P1-1）；0 = 关闭缓冲、全部透传（A/B 对照开关）。
        // 线程安全: 构造期单线程。
        BufferedWritableFile(std::unique_ptr<WritableFile> target, size_t buffer_bytes)
            : target_(std::move(target)), capacity_(buffer_bytes) {
            // 以底层当前大小为逻辑末尾起点（支持追加已存在文件）。
            logical_end_ = target_ ? target_->Size() : 0;
            pending_offset_ = logical_end_;
            if (capacity_ > 0) buffer_.reserve(capacity_);
        }

        // 析构必须把残留字节刷出去，否则最后不足一个缓冲的数据会静默丢失。
        // 失败只能记录：析构不允许抛异常，调用方应在 Finish/Close 处显式 Sync。
        ~BufferedWritableFile() override {
            if (!buffer_.empty() && target_) {
                Status st = Drain();
                if (!st.ok())
                    std::fprintf(stderr, "[lsm] buffered file final drain failed: %s\n",
                        st.ToString().c_str());
            }
        }

        BufferedWritableFile(const BufferedWritableFile&) = delete;
        BufferedWritableFile& operator=(const BufferedWritableFile&) = delete;

        // 功能: 顺序追加 data。小写聚合进缓冲；容量 0 时直接透传底层。
        // 返回: OK 或 IOError；一旦出错记录 error_，后续调用快速失败（粘性错误）。
        // 线程安全: 同一时刻单线程操作（与底层 WritableFile 契约一致）。
        Status Append(const Slice& data) override {
            if (!target_) return Status::IOError("file not open");
            if (!error_.ok()) return error_;
            // 分支：缓冲关闭（capacity_=0），行为退化为纯透传装饰器。
            if (capacity_ == 0) {
                Status st = target_->Append(data);
                if (!st.ok()) { error_ = st; return st; }
                logical_end_ += data.size();
                pending_offset_ = logical_end_;
                return Status::OK();
            }
            return AppendContiguous(data);
        }

        // 功能: 在指定 offset 写入 data（TableBuilder 的主要写入口）。
        // 原理: offset 恰为逻辑末尾 → 顺序追加走缓冲（热点快路径）；
        //   覆盖/跳跃写 → 先排空缓冲再直写，保证底层字节序与调用序一致。
        // 参数: data 待写字节；offset 文件内偏移（字节）。返回: OK/错误。
        // 线程安全: 同 Append，单线程操作。
        Status AppendAt(const Slice& data, uint64_t offset) override {
            if (!target_) return Status::IOError("file not open");
            if (!error_.ok()) return error_;
            // 分支：缓冲关闭，直接透传并按写入末端推高逻辑大小。
            if (capacity_ == 0) {
                Status st = target_->AppendAt(data, offset);
                if (!st.ok()) { error_ = st; return st; }
                const uint64_t end = offset + data.size();
                if (end > logical_end_) logical_end_ = end;
                pending_offset_ = logical_end_;
                return Status::OK();
            }
            // 顺序追加（TableBuilder 的正常路径）走缓冲。
            if (offset == logical_end_) return AppendContiguous(data);

            // 覆盖或跳跃写：先排空，保证底层字节顺序与调用顺序一致。
            Status st = Drain();
            if (!st.ok()) { error_ = st; return st; }
            st = target_->AppendAt(data, offset);
            if (!st.ok()) { error_ = st; return st; }
            // 非连续写可能改变文件实际大小，向底层重新取真值。
            logical_end_ = target_->Size();
            pending_offset_ = logical_end_;
            return Status::OK();
        }

        // Flush 只保证字节交给底层文件，不保证落盘（与底层 Flush 语义一致）。
        // 先 Drain 把缓冲字节交给底层，再调底层 Flush；持久化必须走 Sync。
        Status Flush() override {
            if (!target_) return Status::IOError("file not open");
            if (!error_.ok()) return error_;
            Status st = Drain();
            if (!st.ok()) { error_ = st; return st; }
            st = target_->Flush();
            if (!st.ok()) error_ = st;
            return st;
        }

        // Sync 必须先把用户态缓冲排空，再让底层做 fdatasync / FlushFileBuffers。
        // 关键: 顺序不可颠倒——否则仍在用户态的字节刷不到盘，破坏持久性语义。
        // 返回: OK/错误（粘性记录）。线程安全: 单线程操作。
        Status Sync() override {
            if (!target_) return Status::IOError("file not open");
            if (!error_.ok()) return error_;
            Status st = Drain();
            if (!st.ok()) { error_ = st; return st; }
            st = target_->Sync();
            if (!st.ok()) error_ = st;
            return st;
        }

        void SetPreallocation(size_t bytes) override {
            if (target_) target_->SetPreallocation(bytes);
        }

        // 预分配按逻辑末尾计算，缓冲里尚未下发的字节也算进长度。
        Status PrepareWrite(uint64_t offset, size_t len) override {
            if (!target_) return Status::IOError("file not open");
            return target_->PrepareWrite(offset, len);
        }

        // 逻辑大小（字节）：已下发的字节 + 仍在缓冲里的字节。
        // 对调用方而言写入即生效，无需关心是否已下发。
        uint64_t Size() const override { return logical_end_; }

    private:
        // 功能: 顺序追加的缓冲路径（调用方保证 offset == logical_end_）。
        // 分支: >= 容量的大写入先排空再透传（免多余 memcpy）；缓冲装不下
        //   本次小写则先排空腾位；其余情况仅 memcpy 进缓冲，零系统调用。
        Status AppendContiguous(const Slice& data) {
            if (buffer_.empty()) pending_offset_ = logical_end_;
            // 大写入直接透传，避免一次多余的 memcpy。
            if (data.size() >= capacity_) {
                Status st = Drain();
                if (!st.ok()) { error_ = st; return st; }
                st = target_->Append(data);
                if (!st.ok()) { error_ = st; return st; }
                logical_end_ += data.size();
                pending_offset_ = logical_end_;
                return Status::OK();
            }
            // 分支：剩余容量不足，先整批下发旧缓冲再容纳新数据。
            if (buffer_.size() + data.size() > capacity_) {
                Status st = Drain();
                if (!st.ok()) { error_ = st; return st; }
                pending_offset_ = logical_end_;
            }
            buffer_.append(data.data(), data.size());
            logical_end_ += data.size();
            return Status::OK();
        }

        // 功能: 把缓冲字节一次性下发底层并清空（空缓冲为无操作）。
        // 返回: OK/底层错误；失败时缓冲保留原样，由 error_ 粘性上报。
        Status Drain() {
            if (buffer_.empty()) return Status::OK();
            // buffer_ 恒为文件末尾的连续段，直接 Append 即可。
            Status st = target_->Append(Slice(buffer_));
            if (!st.ok()) return st;
            buffer_.clear();
            pending_offset_ = logical_end_;
            return Status::OK();
        }

        // 以下成员均由单线程契约保护（无内部锁）。
        std::unique_ptr<WritableFile> target_;   // 底层文件，独占所有权
        size_t   capacity_ = 0;                  // 缓冲容量（字节）；0=关闭缓冲，构造后不变
        std::string buffer_;                     // 待下发字节：文件逻辑末尾的连续段
        uint64_t logical_end_ = 0;               // 逻辑文件大小（字节）= 已下发 + 缓冲中
        uint64_t pending_offset_ = 0;            // 缓冲段在文件中的起始偏移（字节）
        Status   error_;                         // 粘性错误：首次失败后所有操作快速失败
    };

} // namespace lsm