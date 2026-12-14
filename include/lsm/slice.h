// ============================================================================
// 文件: include/lsm/slice.h
// 模块: 字节切片（Slice）
// 职责: 提供零拷贝的只读字节串视图，贯穿 memtable、SST、比较器与缓存等全部读写路径。
//
// 设计要点:
//   - 仅保存 (指针, 长度)，不持有存储；拷贝 Slice 是 O(1)，不复制底层字节。
//   - compare 用 memcmp 做无符号字节序比较，前缀相同再比长度（LevelDB 语义）。
//   - 热路径（CompareUserKeys、compaction 归并判重等）直接比较 Slice，
//     避免 ToString 带来的堆分配与拷贝（性能优化 4.2 / 5.3）。
// 性能相关: 消除逐记录字符串拷贝是读路径与 compaction 吞吐的基础优化之一。
// 注意事项: 底层存储的生命周期必须覆盖 Slice 的使用期；悬垂指针是未定义行为。
//   本类自身无锁、无内部可变状态，多线程只读共享安全。
// ============================================================================
#pragma once
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <algorithm>

namespace lsm {

// 只读字节串视图：不管理内存，仅引用外部存储（对标 LevelDB Slice）。
// 线程安全: 无内部可变状态，同一 Slice 可被多线程并发只读。
class Slice {
public:
    // 默认构造为空切片（data=nullptr, size=0）。
    Slice() noexcept = default;
    // 从裸指针 + 长度构造；调用方保证 [d, d+n) 在使用期内有效。
    Slice(const char* d, size_t n) noexcept : data_(d), size_(n) {}
    // 从 C 字符串构造，按首个 '\0' 确定长度；不复制，调用方保证存储生命周期。
    // 此精确匹配重载也避免字符串字面量在 string/string_view 间转换时产生歧义。
    Slice(const char* s) noexcept
        : data_(s), size_(s ? std::strlen(s) : 0) {}
    // 从 string 构造（隐式转换）；s 发生扩容/析构后本切片即悬垂。
    Slice(const std::string& s) noexcept : data_(s.data()), size_(s.size()) {}
    // 从 string_view 构造（隐式转换），同样不拷贝字节。
    Slice(std::string_view s) noexcept : data_(s.data()), size_(s.size()) {}

    const char* data()  const noexcept { return data_; }   // 起始指针（可能为 nullptr）
    size_t      size()  const noexcept { return size_; }   // 字节数
    bool        empty() const noexcept { return size_ == 0; }  // 是否空切片
    // 下标访问；不做越界检查，i 必须 < size()。
    char operator[](size_t i) const noexcept { return data_[i]; }

    // 拷贝为新 string（发生堆分配）；仅在确需持有数据时使用，热路径禁用。
    std::string      ToString() const { return {data_, size_}; }
    // 零拷贝转 string_view，供热路径使用（5.3：避免 ToString 拷贝）。
    std::string_view ToView()   const noexcept { return {data_, size_}; }

    // 功能: 字典序比较，返回 <0 / 0 / >0（本切片相对 b 的小/等/大）。
    // 原理: 先 memcmp 公共长度（按无符号字节序，与 internal_key 排序一致），
    //   公共前缀相同则短者在前；n==0 时跳过 memcmp，避免空指针传入。
    // 线程安全: 纯只读，可并发调用。
    int compare(const Slice& b) const noexcept {
        size_t n = std::min(size_, b.size_);
        int r = (n == 0) ? 0 : std::memcmp(data_, b.data_, n);
        if (r != 0) return r;
        return (size_ < b.size_) ? -1 : (size_ > b.size_ ? 1 : 0);
    }

private:
    const char* data_ = nullptr;   // 指向外部存储的起始字节；不持有所有权
    size_t      size_ = 0;         // 字节数；构造后不可变，天然线程安全
};

// 关系运算符：全部基于 compare 的字节序语义，零拷贝、可并发调用。
inline bool operator==(const Slice& a, const Slice& b) noexcept { return a.compare(b) == 0; }
inline bool operator!=(const Slice& a, const Slice& b) noexcept { return a.compare(b) != 0; }
inline bool operator< (const Slice& a, const Slice& b) noexcept { return a.compare(b) <  0; }

} // namespace lsm
