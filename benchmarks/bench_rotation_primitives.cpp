// ============================================================================
// 文件: benchmarks/bench_rotation_primitives.cpp
// 模块: 轮转 I/O 原语微基准（对照各参照产品的技术实现）
// 职责: 在本机隔离测量「memtable/WAL 轮转」路径上每个 I/O 原语的单独成本，
//       用于回答「单独改一项技术实现能省多少」，供决策用。
//
// 对照项（对应调研结论）:
//   [create_plain]   NewWritableFile + close          —— 旧版 Reset 的纯建文件
//   [create_durable] CreateFileDurable(temp+rename)   —— 当前 CreateFileDurable
//   [create_prealloc] NewWritableFile + 写 128KB+close —— fallocate 预分配代理
//   [syncdir]        SyncDir                            —— 轮转后的目录 fsync
//   [fsync_small]    Append(64B)+Sync                   —— WAL FinalSync / 预算同步
//   [manifest_append] 追加 200B + Sync (连续)           —— MANIFEST LogAndApply
//
// 用法: bench_rotation_primitives [db-root]
//   默认 db-root = ./out/rotation_primitive_tmp（会清空重建）。
// ============================================================================
#include "lsm/env.h"
#include "lsm/slice.h"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

namespace fs = std::filesystem;
using lsm::FileSystem;
using lsm::Slice;
using lsm::Status;
using Clock = std::chrono::steady_clock;

namespace {

// 功能: 跑 iters 次 body，返回每次平均微秒。中途失败打印并返回 0。
double Measure(int iters, const std::function<bool(int)>& body) {
    const auto t0 = Clock::now();
    int ok = 0;
    for (int i = 0; i < iters; ++i) {
        if (body(i)) ++ok;
    }
    const auto t1 = Clock::now();
    const double us = std::chrono::duration<double, std::micro>(t1 - t0).count();
    if (ok != iters) {
        std::fprintf(stderr, "  (仅 %d/%d 次成功)\n", ok, iters);
    }
    return ok == 0 ? 0.0 : us / ok;
}

std::string PathIn(const fs::path& dir, const std::string& name) {
    return (dir / name).string();
}

} // namespace

int main(int argc, char** argv) {
    const fs::path root = argc > 1 ? fs::path(argv[1])
                                   : fs::path("out") / "rotation_primitive_tmp";
    std::error_code ec;
    fs::remove_all(root, ec);
    fs::create_directories(root, ec);
    if (ec) {
        std::fprintf(stderr, "cannot prepare dir: %s\n", ec.message().c_str());
        return 2;
    }

    FileSystem* fsys = FileSystem::Default();
    std::printf("=== 轮转 I/O 原语微基准 (%s) ===\n",
        root.string().c_str());
    std::printf("  (数值为单次操作平均微秒；小即好)\n\n");

    // —— 1. 纯建文件（旧版 Reset 的 NewWritableFile）——
    {
        const int n = 200;
        const double us = Measure(n, [&](int i) {
            const std::string p = PathIn(root, "plain-" + std::to_string(i));
            std::unique_ptr<lsm::WritableFile> f;
            Status st = fsys->NewWritableFile(p, &f);
            if (!st.ok()) { std::fprintf(stderr, "plain: %s\n", st.ToString().c_str()); return false; }
            f.reset();
            return fsys->DeleteFile(p).ok();
        });
        std::printf("[create_plain]   %8.1f us/op  (纯创建+关闭)\n", us);
    }

    // —— 2. 耐久创建（当前 CreateFileDurable: temp+rename）——
    {
        const int n = 50;
        const double us = Measure(n, [&](int i) {
            const std::string p = PathIn(root, "durable-" + std::to_string(i));
            std::unique_ptr<lsm::WritableFile> f;
            Status st = fsys->CreateFileDurable(p, &f, /*replace_existing=*/false);
            if (!st.ok()) { std::fprintf(stderr, "durable: %s\n", st.ToString().c_str()); return false; }
            f.reset();
            return fsys->DeleteFile(p).ok();
        });
        std::printf("[create_durable] %8.1f us/op  (temp+rename+重开)\n", us);
    }

    // —— 3. 预分配代理（创建 + 一次性写 128KB，对应 fallocate/预分配段）——
    {
        const int n = 50;
        static const std::string block(128 * 1024, 'x');
        const double us = Measure(n, [&](int i) {
            const std::string p = PathIn(root, "prealloc-" + std::to_string(i));
            std::unique_ptr<lsm::WritableFile> f;
            Status st = fsys->NewWritableFile(p, &f);
            if (!st.ok()) { std::fprintf(stderr, "prealloc: %s\n", st.ToString().c_str()); return false; }
            st = f->Append(Slice(block));
            if (!st.ok()) { std::fprintf(stderr, "prealloc append: %s\n", st.ToString().c_str()); return false; }
            f.reset();
            return fsys->DeleteFile(p).ok();
        });
        std::printf("[create_prealloc]%8.1f us/op  (创建+写128KB)\n", us);
    }

    // —— 4. 目录同步 SyncDir ——
    {
        const int n = 50;
        const double us = Measure(n, [&](int) {
            return fsys->SyncDir(root.string()).ok();
        });
        std::printf("[syncdir]        %8.1f us/op  (目录 fsync)\n", us);
    }

    // —— 5. 小文件 fsync（WAL FinalSync / 预算同步）——
    {
        const int n = 50;
        const std::string p = PathIn(root, "wal-sync");
        const double us = Measure(n, [&](int i) {
            std::unique_ptr<lsm::WritableFile> f;
            Status st = fsys->NewWritableFile(p, &f);
            if (!st.ok()) return false;
            static const std::string rec(64, 'a');
            st = f->Append(Slice(rec));
            if (!st.ok()) return false;
            st = f->Sync();
            if (!st.ok()) return false;
            f.reset();
            (void)i;
            return true;
        });
        std::printf("[fsync_small]    %8.1f us/op  (Append64B+Sync)\n", us);
        (void)fsys->DeleteFile(p);
    }

    // —— 6. MANIFEST 追加 + fsync（连续追加，对应 LogAndApply）——
    {
        const int n = 50;
        const std::string p = PathIn(root, "manifest");
        std::unique_ptr<lsm::WritableFile> f;
        Status st = fsys->NewAppendableFile(p, &f);
        if (!st.ok()) { std::fprintf(stderr, "manifest open: %s\n", st.ToString().c_str()); return 2; }
        static const std::string rec(200, 'm');
        const double us = Measure(n, [&](int) {
            Status s = f->Append(Slice(rec));
            if (!s.ok()) return false;
            s = f->Sync();
            return s.ok();
        });
        f.reset();
        std::printf("[manifest_append]%8.1f us/op  (追加200B+Sync)\n", us);
        (void)fsys->DeleteFile(p);
    }

    std::printf("\n=== 参考：当前每轮转成本估算 ===\n");
    std::printf("  (见 docs/写性能回归根因定位: 每轮转 = create_durable + syncdir\n");
    std::printf("   + 2×manifest_append(tag7/tag8) + fsync_small(FinalSync))\n");

    fs::remove_all(root, ec);
    return 0;
}
